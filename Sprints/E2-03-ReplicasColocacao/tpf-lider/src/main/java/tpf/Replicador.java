package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * Caminho de escrita replicada: continua o caminho do E2-02 depois de o chunk ser selado e gravado em
 * selados/.
 *
 * <pre>
 * 1. o chunk entra no catálogo SELADO
 * 2. reserveAndChoose(chunkId, tamanho, R, {}) — com menos de R réplicas, SUBREPLICADO e envia às que há
 * 3. STORE;chunkId;hdrB64;binB64 publicado em tpf-r-&lt;id&gt; de cada réplica escolhida
 * 4. ACK;id;chunkId;sha256 aceite só se sha256 = chunkId, id = id autenticado da ligação e a réplica
 *    recebeu o STORE deste chunk; a réplica passa a ser uma cópia no catálogo
 * 5. DURAVEL quando os ACK válidos chegam a max(W_MIN, ⌊R/2⌋+1)
 * 6. passado ACK_TIMEOUT_MS com menos de R cópias: liberta as reservas pendentes e repete
 *    reserveAndChoose(chunkId, tamanho, R − confirmadas, tentadas), até R cópias ou MAX_RONDAS rondas
 *    (mesmo que o chunk já seja DURAVEL)
 * 7. o catálogo é reescrito de forma atómica a cada alteração (Catalog)
 * </pre>
 *
 * <p>Concorrência: replicar é chamado pela thread da selagem ou da rajada (com o monitor do LeaderBot),
 * onAck pelas threads do WebSocket e fimDeRonda pelo temporizador dos ACK. Os três são synchronized no
 * Replicador, que guarda o estado das rondas de cada chunk. A ordem de aquisição dos monitores é sempre
 * LeaderBot → Replicador → (ReplicaRegistry | Catalog) → Eventos, e nenhuma destas classes chama as
 * anteriores, por isso não há ciclos de espera.
 */
final class Replicador {

    /** Quem entrega as mensagens às réplicas: o PubSubHub. */
    @FunctionalInterface
    interface Publicador {
        int publish(String topico, String mensagem);
    }

    /** Estado das rondas de STORE de um chunk. */
    private static final class Rondas {
        final String chunkId;
        final long tamanho;
        final Set<String> tentadas = new LinkedHashSet<>(); // receberam STORE deste chunk, em qualquer ronda
        final Set<String> aguardam = new LinkedHashSet<>(); // STORE desta ronda ainda sem ACK, com espaço reservado
        int ronda;
        ScheduledFuture<?> limite;
        boolean concluido;

        Rondas(String chunkId, long tamanho) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
        }
    }

    private final ReplicaRegistry registry;
    private final Catalog catalogo;
    private final Publicador hub;
    private final Path selados;
    private final ScheduledExecutorService temporizador;
    private final BiConsumer<String, String> evento;
    private final int r;
    private final long ackTimeoutMs;
    private final int maxRondas;
    /**
     * chunkId → rondas. Os chunks concluídos ficam no mapa até o líder parar, para um ACK atrasado de uma
     * réplica que recebeu o STORE continuar a ser reconhecido (são poucos bytes por chunk).
     */
    private final Map<String, Rondas> rondas = new HashMap<>();

    Replicador(ReplicaRegistry registry, Catalog catalogo, Publicador hub, Path selados,
               ScheduledExecutorService temporizador, BiConsumer<String, String> evento,
               int r, long ackTimeoutMs, int maxRondas) {
        this.registry = registry;
        this.catalogo = catalogo;
        this.hub = hub;
        this.selados = selados;
        this.temporizador = temporizador;
        this.evento = evento;
        this.r = r;
        this.ackTimeoutMs = ackTimeoutMs;
        this.maxRondas = maxRondas;
    }

    /** Passos 1 a 3 para um chunk acabado de selar: catálogo, primeira ronda de reserva e STORE. */
    synchronized void replicar(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        catalogo.adicionar(chunkId, lsnDe, lsnAte, tamanho);
        Rondas estado = new Rondas(chunkId, tamanho);
        rondas.put(chunkId, estado);
        novaRonda(estado);
    }

    /** Escolhe e reserva as réplicas que faltam, envia-lhes o STORE e agenda o fim da ronda. */
    private void novaRonda(Rondas estado) {
        estado.ronda++;
        if (estado.ronda > 1) {
            evento.accept("RONDA", estado.chunkId + " " + estado.ronda);
        }
        int confirmadas = catalogo.copias(estado.chunkId).size();
        List<String> escolhidas = registry.reserveAndChoose(estado.chunkId, estado.tamanho, r - confirmadas,
                estado.tentadas);
        if (confirmadas + escolhidas.size() < r) {
            evento.accept("SUBREPLICADO", estado.chunkId + " " + (confirmadas + escolhidas.size()) + "/" + r);
        }
        if (!escolhidas.isEmpty()) {
            String store;
            try {
                store = mensagemStore(estado.chunkId);
            } catch (IOException e) {
                evento.accept("ERRO", "store;chunkId=" + estado.chunkId + ";causa=" + Registo.limpar(e.toString()));
                escolhidas.forEach(id -> registry.libertar(id, estado.tamanho));
                escolhidas = List.of();
                store = null;
            }
            for (String id : escolhidas) {
                estado.tentadas.add(id);
                estado.aguardam.add(id);
                int entregues = hub.publish(Wire.topicoReplica(id), store);
                evento.accept("STORE", estado.chunkId + " -> " + id + (entregues == 0 ? " (sem ligacao)" : ""));
            }
        }
        int ronda = estado.ronda;
        estado.limite = temporizador.schedule(() -> fimDeRonda(estado.chunkId, ronda), ackTimeoutMs, TimeUnit.MILLISECONDS);
    }

    /** STORE;chunkId;hdrB64;binB64, com o .hdr e o .bin lidos de selados/. */
    private String mensagemStore(String chunkId) throws IOException {
        Base64.Encoder base64 = Base64.getEncoder();
        byte[] hdr = Files.readAllBytes(selados.resolve(chunkId + ".hdr"));
        byte[] bin = Files.readAllBytes(selados.resolve(chunkId + ".bin"));
        return "STORE;" + chunkId + ";" + base64.encodeToString(hdr) + ";" + base64.encodeToString(bin);
    }

    /**
     * Passo 6, no temporizador dos ACK: liberta as reservas de quem não respondeu e, com menos de R cópias,
     * começa outra ronda que exclui todas as réplicas já tentadas.
     */
    synchronized void fimDeRonda(String chunkId, int ronda) {
        Rondas estado = rondas.get(chunkId);
        if (estado == null || estado.concluido || estado.ronda != ronda) {
            return;
        }
        for (String id : estado.aguardam) {
            registry.libertar(id, estado.tamanho);
            evento.accept("SEM-ACK", chunkId + " " + id);
        }
        estado.aguardam.clear();
        int confirmadas = catalogo.copias(chunkId).size();
        if (confirmadas >= r) {
            concluir(estado);
        } else if (estado.ronda < maxRondas) {
            novaRonda(estado);
        } else {
            evento.accept("SUBREPLICADO", chunkId + " " + confirmadas + "/" + r + " (fim das " + maxRondas + " rondas)");
            concluir(estado);
        }
    }

    /**
     * Passo 4: ACK;id;chunkId;sha256 publicado em tpf-lider pela ligação autenticada como idLigacao. O líder
     * confia no id da ligação (provado pela assinatura Ed25519) e não no id escrito na mensagem.
     */
    synchronized void onAck(String idLigacao, String mensagem) {
        String[] campos = mensagem.split(";", -1);
        if (campos.length != 4) {
            evento.accept("ACK-REJEITADO", "? " + idLigacao + " mal-formado");
            return;
        }
        String idMensagem = campos[1];
        String chunkId = campos[2];
        String hash = campos[3];
        if (!hash.equals(chunkId)) {
            evento.accept("ACK-REJEITADO", chunkId + " " + idLigacao + " hash-difere");
            return;
        }
        if (!idMensagem.equals(idLigacao)) {
            evento.accept("ACK-REJEITADO", chunkId + " " + idLigacao + " id-difere(" + Registo.limpar(idMensagem) + ")");
            return;
        }
        Rondas estado = rondas.get(chunkId);
        if (estado == null || !estado.tentadas.contains(idLigacao)) {
            evento.accept("ACK-REJEITADO", chunkId + " " + idLigacao + " sem-store");
            return;
        }
        boolean aguardava = estado.aguardam.remove(idLigacao);
        Catalog.Confirmacao confirmacao = catalogo.confirmar(chunkId, idLigacao);
        switch (confirmacao) {
            case CHUNK_DESCONHECIDO -> {
                evento.accept("ACK-REJEITADO", chunkId + " " + idLigacao + " chunk-desconhecido");
                return;
            }
            case DUPLICADA -> {
                if (aguardava) {
                    registry.libertar(idLigacao, estado.tamanho);
                }
                return; // a cópia já estava confirmada: um ACK repetido não muda nada
            }
            default -> {
                // ACK dentro do prazo: a reserva passa a usados; um ACK atrasado já não tem reserva, e o HB
                // seguinte da réplica traz os usados certos
                if (aguardava) {
                    registry.confirmarReserva(idLigacao, estado.tamanho);
                }
                evento.accept("ACK", chunkId + " " + idLigacao);
                if (confirmacao == Catalog.Confirmacao.FICOU_DURAVEL) {
                    evento.accept("DURAVEL", chunkId);
                }
            }
        }
        int copias = catalogo.copias(chunkId).size();
        if (copias >= r && !estado.concluido) {
            evento.accept("REPLICADO", chunkId + " " + copias + "/" + r);
            for (String id : estado.aguardam) { // já há R cópias: os STORE ainda pendentes deixam de ser precisos
                registry.libertar(id, estado.tamanho);
            }
            estado.aguardam.clear();
            concluir(estado);
        }
    }

    private void concluir(Rondas estado) {
        estado.concluido = true;
        if (estado.limite != null) {
            estado.limite.cancel(false);
        }
    }

    /**
     * INVENTARIO;id;c1,c2,...: compara o que a réplica tem com o que o catálogo diz que ela tem. Neste sprint
     * só regista as diferenças; a reparação (reconciliação) é do sprint seguinte.
     */
    void onInventario(String idLigacao, String mensagem) {
        String[] campos = mensagem.split(";", -1);
        if (campos.length != 3 || !campos[1].equals(idLigacao)) {
            evento.accept("ERRO", "inventario;id=" + idLigacao + ";mensagem mal formada ou com outro id");
            return;
        }
        Set<String> naReplica = new LinkedHashSet<>();
        if (!campos[2].isEmpty()) {
            for (String id : campos[2].split(",")) {
                naReplica.add(id);
            }
        }
        Set<String> noCatalogo = catalogo.chunksDe(idLigacao);
        List<String> emFalta = new ArrayList<>();
        for (String id : noCatalogo) {
            if (!naReplica.contains(id)) {
                emFalta.add(id);
            }
        }
        int foraDoCatalogo = 0;
        for (String id : naReplica) {
            if (!noCatalogo.contains(id)) {
                foraDoCatalogo++;
            }
        }
        evento.accept("INVENTARIO", idLigacao + " " + naReplica.size() + " chunks;catalogo=" + noCatalogo.size()
                + ";em-falta=" + emFalta.size() + ";fora-do-catalogo=" + foraDoCatalogo);
        for (String id : emFalta) {
            evento.accept("EM-FALTA", id + " " + idLigacao);
        }
    }

    /** Número de chunks com rondas ainda a decorrer (para /estado). */
    synchronized int emCurso() {
        int n = 0;
        for (Rondas estado : rondas.values()) {
            if (!estado.concluido) {
                n++;
            }
        }
        return n;
    }
}
