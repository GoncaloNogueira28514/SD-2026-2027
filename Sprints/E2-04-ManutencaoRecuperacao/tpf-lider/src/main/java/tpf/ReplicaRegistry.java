package tpf;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;

/**
 * Registo das réplicas no líder: estado (VIVA, SUSPEITA, MORTA, dado pelo HeartbeatMonitor de cada uma),
 * quota, usados e versão do manifesto (do último HB) e bytes reservados para STORE ainda sem ACK.
 *
 * <pre>
 * livre efetivo = quota − usados − reservados
 * </pre>
 *
 * <p>Concorrência: é partilhado pelas threads do WebSocket (onHeartbeat), pela thread da selagem e pela
 * da rajada (reserveAndChoose, através do Replicador), pelo reconciliador (reserveAndChoose das
 * reparações, descontar dos DELETE, ordem de resposta), pela recuperação, pelo temporizador dos estados
 * (atualizarEstados), pelo temporizador dos ACK (confirmarReserva e libertar) e pelas threads do JDA
 * (/estado e /replica-remover). Todos os métodos são synchronized no próprio registo. Em particular, a
 * escolha das réplicas e a reserva do espaço acontecem na mesma secção sincronizada (reserveAndChoose):
 * dois chunks selados ou reparados ao mesmo tempo nunca veem o mesmo espaço livre e nunca ultrapassam a
 * quota de uma réplica. O registo nunca chama o Catalog nem o Replicador, por isso o seu monitor vem
 * sempre depois dos deles e não há ciclos de espera.
 */
final class ReplicaRegistry {

    /** Dados de uma réplica; só são lidos e alterados com o monitor do registo adquirido. */
    private static final class InfoReplica {
        final HeartbeatMonitor monitor;
        long quota;
        long usados;
        long reservados;
        long versaoManifesto;

        InfoReplica(HeartbeatMonitor monitor) {
            this.monitor = monitor;
        }

        long livre() {
            return quota - usados - reservados;
        }
    }

    /** Fotografia de uma réplica para /estado, tirada dentro da secção sincronizada. */
    record Vista(String id, HeartbeatMonitor.Estado estado, long quota, long usados, long reservados, long silencioMs,
                 long versaoManifesto) {
        long livre() {
            return quota - usados - reservados;
        }
    }

    private final Map<String, InfoReplica> replicas = new TreeMap<>(); // ordenado por id: /estado estável
    private final BiConsumer<String, String> evento;
    private final LongSupplier relogio;
    private final long suspeitaMs;
    private final long mortaMs;

    /**
     * @param evento  destino dos eventos ESTADO, SUSPEITA e MORTA (tipo, detalhe)
     * @param relogio relógio monotónico em ms (no líder, System.nanoTime() / 1 000 000)
     */
    ReplicaRegistry(BiConsumer<String, String> evento, LongSupplier relogio, long suspeitaMs, long mortaMs) {
        this.evento = evento;
        this.relogio = relogio;
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
    }

    ReplicaRegistry(BiConsumer<String, String> evento) {
        this(evento, () -> System.nanoTime() / 1_000_000, Wire.SUSPEITA_MS, Wire.MORTA_MS);
    }

    /** Réplica registada (replicas.txt) mas ainda sem heartbeats: entra MORTA, sem quota, e não é candidata. */
    synchronized void conhecer(String id) {
        replicas.computeIfAbsent(id, k -> new InfoReplica(new HeartbeatMonitor(suspeitaMs, mortaMs, relogio.getAsLong())));
    }

    /** HB sem versão do manifesto (E2-03). */
    synchronized void onHeartbeat(String id, long usados, long quota) {
        onHeartbeat(id, usados, quota, 0);
    }

    /** HB;id;usados;quota;versaoManifesto: atualiza os dados e põe a réplica VIVA. */
    synchronized void onHeartbeat(String id, long usados, long quota, long versaoManifesto) {
        long agora = relogio.getAsLong();
        InfoReplica info = replicas.computeIfAbsent(id,
                k -> new InfoReplica(new HeartbeatMonitor(suspeitaMs, mortaMs, agora)));
        info.usados = usados;
        info.quota = quota;
        info.versaoManifesto = versaoManifesto;
        HeartbeatMonitor.Estado antigo = info.monitor.onHeartbeat(agora);
        if (antigo != HeartbeatMonitor.Estado.VIVA) {
            evento.accept("ESTADO", id + " " + antigo + " -> " + HeartbeatMonitor.Estado.VIVA);
        }
    }

    /** Chamado periodicamente: aplica SUSPEITA_MS e MORTA_MS e regista cada transição. */
    synchronized void atualizarEstados() {
        atualizarEstados(relogio.getAsLong());
    }

    synchronized void atualizarEstados(long agora) {
        for (Map.Entry<String, InfoReplica> e : replicas.entrySet()) {
            HeartbeatMonitor monitor = e.getValue().monitor;
            HeartbeatMonitor.Estado antigo = monitor.atualizar(agora);
            HeartbeatMonitor.Estado novo = monitor.estado();
            if (novo != antigo) {
                evento.accept("ESTADO", e.getKey() + " " + antigo + " -> " + novo);
                // E2-04: eventos próprios, usados pelo ArquivoCheck para medir a janela de reparação
                evento.accept(novo.name(), e.getKey());
            }
        }
    }

    /**
     * Escolhe até count réplicas para o chunk e reserva-lhes tamanho bytes, numa única secção
     * sincronizada: as candidatas são as réplicas que não estão MORTA nem em exclude, com o seu espaço
     * livre efetivo, e a escolha é a de Placement.choose. Com a falha 1 (-Dtpf.falha=sem-reserva) a
     * reserva fica desativada, para mostrar a sobreposição de quotas.
     */
    synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        if (count <= 0) {
            return List.of();
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatas(), exclude);
        if (!Wire.falha("sem-reserva")) {
            for (String id : escolhidas) {
                replicas.get(id).reservados += tamanho;
            }
        }
        return escolhidas;
    }

    /** Há pelo menos uma réplica não MORTA, fora de exclude, onde caiba um chunk de tamanho bytes. */
    synchronized boolean haCandidatas(long tamanho, Set<String> exclude) {
        return !Placement.choose("", tamanho, 1, candidatas(), exclude).isEmpty();
    }

    /** Réplicas que não estão MORTA, com o seu espaço livre efetivo. */
    private Map<String, Long> candidatas() {
        Map<String, Long> vivas = new LinkedHashMap<>();
        for (Map.Entry<String, InfoReplica> e : replicas.entrySet()) {
            InfoReplica info = e.getValue();
            if (info.monitor.estado() != HeartbeatMonitor.Estado.MORTA) {
                vivas.put(e.getKey(), info.livre());
            }
        }
        return vivas;
    }

    /** ACK válido: os tamanho bytes passam de reservados para usados. */
    synchronized void confirmarReserva(String id, long tamanho) {
        InfoReplica info = replicas.get(id);
        if (info != null) {
            info.reservados = Math.max(0, info.reservados - tamanho);
            info.usados += tamanho;
        }
    }

    /** Fim do ACK_TIMEOUT_MS sem ACK (ou STORE cancelado): os tamanho bytes deixam de estar reservados. */
    synchronized void libertar(String id, long tamanho) {
        InfoReplica info = replicas.get(id);
        if (info != null) {
            info.reservados = Math.max(0, info.reservados - tamanho);
        }
    }

    /**
     * DELETE enviado: desconta já os tamanho bytes dos usados, para a colocação não subestimar o espaço
     * livre até ao HB seguinte (que traz o valor certo).
     */
    synchronized void descontar(String id, long tamanho) {
        InfoReplica info = replicas.get(id);
        if (info != null) {
            info.usados = Math.max(0, info.usados - tamanho);
        }
    }

    /** /replica-remover: a réplica deixa de existir para a colocação. Devolve false se não era conhecida. */
    synchronized boolean remover(String id) {
        InfoReplica info = replicas.remove(id);
        if (info != null) {
            evento.accept("ESTADO", id + " " + info.monitor.estado() + " -> REMOVIDA");
        }
        return info != null;
    }

    synchronized Set<String> ids() {
        return new HashSet<>(replicas.keySet());
    }

    /** Estado da réplica, ou null se não for conhecida (por exemplo, depois de /replica-remover). */
    synchronized HeartbeatMonitor.Estado estado(String id) {
        InfoReplica info = replicas.get(id);
        return info == null ? null : info.monitor.estado();
    }

    /** Instante (relógio monotónico) do último heartbeat da réplica, ou Long.MIN_VALUE se não for conhecida. */
    synchronized long instanteUltimoHb(String id) {
        InfoReplica info = replicas.get(id);
        return info == null || !info.monitor.recebeuHb() ? Long.MIN_VALUE : info.monitor.ultimoHb();
    }

    /** Já enviou algum heartbeat desde que o líder arrancou. */
    synchronized boolean jaEsteveViva(String id) {
        InfoReplica info = replicas.get(id);
        return info != null && info.monitor.recebeuHb();
    }

    /** Réplicas no estado VIVA. */
    synchronized List<String> vivas() {
        List<String> lista = new ArrayList<>();
        replicas.forEach((id, info) -> {
            if (info.monitor.estado() == HeartbeatMonitor.Estado.VIVA) {
                lista.add(id);
            }
        });
        return lista;
    }

    /** Réplicas que não estão MORTA (VIVA e SUSPEITA). */
    synchronized List<String> naoMortas() {
        return new ArrayList<>(candidatas().keySet());
    }

    /**
     * As réplicas de ids que não estão MORTA, da que deve ser tentada primeiro para a última: VIVA antes de
     * SUSPEITA e, dentro de cada estado, a de menor atraso médio dos heartbeats (desempate pelo id).
     */
    synchronized List<String> ordenarPorResposta(Collection<String> ids) {
        List<String> lista = new ArrayList<>();
        for (String id : ids) {
            InfoReplica info = replicas.get(id);
            if (info != null && info.monitor.estado() != HeartbeatMonitor.Estado.MORTA) {
                lista.add(id);
            }
        }
        lista.sort(Comparator.comparing((String id) -> replicas.get(id).monitor.estado())
                .thenComparingDouble(id -> replicas.get(id).monitor.atrasoMedio())
                .thenComparing(Comparator.naturalOrder()));
        return lista;
    }

    /** Espaço livre efetivo da réplica, ou -1 se não for conhecida. */
    synchronized long livre(String id) {
        InfoReplica info = replicas.get(id);
        return info == null ? -1 : info.livre();
    }

    synchronized long reservados(String id) {
        InfoReplica info = replicas.get(id);
        return info == null ? 0 : info.reservados;
    }

    /** Versão do manifesto que a réplica anunciou no último HB (0 se nenhuma). */
    synchronized long versaoManifesto(String id) {
        InfoReplica info = replicas.get(id);
        return info == null ? 0 : info.versaoManifesto;
    }

    /** Fotografia coerente de todas as réplicas, por ordem de id. */
    synchronized List<Vista> vistas() {
        long agora = relogio.getAsLong();
        List<Vista> lista = new ArrayList<>();
        for (Map.Entry<String, InfoReplica> e : replicas.entrySet()) {
            InfoReplica info = e.getValue();
            lista.add(new Vista(e.getKey(), info.monitor.estado(), info.quota, info.usados, info.reservados,
                    info.monitor.silencio(agora), info.versaoManifesto));
        }
        return lista;
    }
}
