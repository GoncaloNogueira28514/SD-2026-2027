package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.IntSupplier;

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
 * <p>E2-04: R passa a poder mudar (/config r), e o reconciliador usa este mesmo caminho para as
 * reparações (reparar): o STORE de reparação marca a réplica como tentada, e o ACK é aceite e acrescenta a
 * cópia ao catálogo exatamente como um ACK da escrita normal. A decisão de reparar volta a contar as cópias
 * dentro do monitor do Replicador, onde também se processam os ACK: o reconciliador nunca repara um chunk
 * com base numa contagem que um ACK concorrente já tornou falsa.
 *
 * <p>Concorrência: replicar é chamado pela thread da selagem ou da rajada (com o monitor do LeaderBot),
 * reparar pelo reconciliador, onAck pelas threads do WebSocket e fimDeRonda/fimDeReparacao pelo
 * temporizador dos ACK. Todos são synchronized no Replicador, que guarda o estado das rondas de cada chunk.
 * A ordem de aquisição dos monitores é sempre LeaderBot → Replicador → Catalog → ReplicaRegistry →
 * Eventos, e nenhuma destas classes chama as anteriores, por isso não há ciclos de espera.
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
        /** E2-04: STORE de reparação ainda sem ACK, com espaço reservado, e o fim do respetivo prazo. */
        final Map<String, ScheduledFuture<?>> reparacao = new LinkedHashMap<>();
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
    private final IntSupplier r;
    private final long ackTimeoutMs;
    private final int maxRondas;
    /**
     * chunkId → rondas. Os chunks concluídos ficam no mapa até o líder parar, para um ACK atrasado de uma
     * réplica que recebeu o STORE continuar a ser reconhecido (são poucos bytes por chunk).
     */
    private final Map<String, Rondas> rondas = new HashMap<>();
    /**
     * E2-04: chamado quando um chunk passa a DURAVEL (o reconciliador publica logo um manifesto novo, para a
     * recuperação total o conhecer). Não pode bloquear nem adquirir monitores: só agenda trabalho.
     */
    private volatile Runnable aoFicarDuravel = () -> { };

    Replicador(ReplicaRegistry registry, Catalog catalogo, Publicador hub, Path selados,
               ScheduledExecutorService temporizador, BiConsumer<String, String> evento,
               int r, long ackTimeoutMs, int maxRondas) {
        this(registry, catalogo, hub, selados, temporizador, evento, () -> r, ackTimeoutMs, maxRondas);
    }

    Replicador(ReplicaRegistry registry, Catalog catalogo, Publicador hub, Path selados,
               ScheduledExecutorService temporizador, BiConsumer<String, String> evento,
               IntSupplier r, long ackTimeoutMs, int maxRondas) {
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

    void aoFicarDuravel(Runnable acao) {
        this.aoFicarDuravel = acao;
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
        int rAtual = r.getAsInt();
        estado.ronda++;
        if (estado.ronda > 1) {
            evento.accept("RONDA", estado.chunkId + " " + estado.ronda);
        }
        int confirmadas = catalogo.copias(estado.chunkId).size();
        List<String> escolhidas = registry.reserveAndChoose(estado.chunkId, estado.tamanho, rAtual - confirmadas,
                estado.tentadas);
        if (confirmadas + escolhidas.size() < rAtual) {
            evento.accept("SUBREPLICADO", estado.chunkId + " " + (confirmadas + escolhidas.size()) + "/" + rAtual);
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
        byte[] hdr = Files.readAllBytes(selados.resolve(chunkId + ".hdr"));
        byte[] bin = Files.readAllBytes(selados.resolve(chunkId + ".bin"));
        return new Wire.Store(chunkId, hdr, bin).encode();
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
        int rAtual = r.getAsInt();
        if (confirmadas >= rAtual) {
            concluir(estado);
        } else if (estado.ronda < maxRondas) {
            novaRonda(estado);
        } else {
            evento.accept("SUBREPLICADO", chunkId + " " + confirmadas + "/" + rAtual + " (fim das " + maxRondas + " rondas)");
            concluir(estado);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Reparação (E2-04), pedida pelo reconciliador
    // ---------------------------------------------------------------------------------------------

    /**
     * Repara um chunk subreplicado: volta a contar as cópias em réplicas não MORTA (dentro deste monitor,
     * onde os ACK também são processados), escolhe e reserva os destinos que faltam com reserveAndChoose,
     * excluindo todas as réplicas que já têm o chunk no catálogo, e envia-lhes o STORE. Não faz nada se o
     * chunk ainda tiver rondas ou reparações em curso, ou se já tiver R cópias.
     *
     * @param store a mensagem STORE já construída (com os bytes de selados/ ou obtidos por FETCH)
     * @return as réplicas a quem o STORE foi enviado (vazio se não houve reparação)
     */
    synchronized List<String> reparar(String chunkId, long tamanho, String store) {
        Rondas estado = rondas.computeIfAbsent(chunkId, k -> {
            Rondas novo = new Rondas(chunkId, tamanho); // chunk de um arranque anterior ou recuperado
            novo.concluido = true;
            return novo;
        });
        if (!estado.concluido || !estado.reparacao.isEmpty()) {
            return List.of();
        }
        int faltam = r.getAsInt() - catalogo.copiasNaoMortas(chunkId, registry).size();
        if (faltam <= 0) {
            return List.of();
        }
        Set<String> excluir = new LinkedHashSet<>(catalogo.copias(chunkId)); // incluindo as que estão em réplicas MORTA
        List<String> destinos = registry.reserveAndChoose(chunkId, tamanho, faltam, excluir);
        for (String id : destinos) {
            estado.tentadas.add(id);
            ScheduledFuture<?> prazo = temporizador.schedule(() -> fimDeReparacao(chunkId, id), ackTimeoutMs,
                    TimeUnit.MILLISECONDS);
            estado.reparacao.put(id, prazo);
            int entregues = hub.publish(Wire.topicoReplica(id), store);
            evento.accept("STORE", chunkId + " -> " + id + " (reparacao" + (entregues == 0 ? ", sem ligacao)" : ")"));
        }
        return destinos;
    }

    /** Fim do prazo de um STORE de reparação sem ACK: liberta a reserva. O reconciliador volta a tentar. */
    synchronized void fimDeReparacao(String chunkId, String replica) {
        Rondas estado = rondas.get(chunkId);
        if (estado != null && estado.reparacao.remove(replica) != null) {
            registry.libertar(replica, estado.tamanho);
            evento.accept("SEM-ACK", chunkId + " " + replica + " (reparacao)");
        }
    }

    // ---------------------------------------------------------------------------------------------
    // ACK
    // ---------------------------------------------------------------------------------------------

    /**
     * Passo 4: ACK;id;chunkId;sha256 publicado em tpf-lider pela ligação autenticada como idLigacao. O líder
     * confia no id da ligação (provado pela assinatura Ed25519) e não no id escrito na mensagem. Serve para a
     * escrita normal e para as reparações.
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
        ScheduledFuture<?> prazoReparacao = estado.reparacao.remove(idLigacao);
        if (prazoReparacao != null) {
            prazoReparacao.cancel(false);
            aguardava = true;
        }
        Catalog.Confirmacao confirmacao = catalogo.confirmar(chunkId, idLigacao);
        switch (confirmacao) {
            case CHUNK_DESCONHECIDO -> {
                if (aguardava) {
                    registry.libertar(idLigacao, estado.tamanho);
                }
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
                    aoFicarDuravel.run();
                }
            }
        }
        int copias = catalogo.copias(chunkId).size();
        int rAtual = r.getAsInt();
        if (copias >= rAtual && !estado.concluido) {
            evento.accept("REPLICADO", chunkId + " " + copias + "/" + rAtual);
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

    // ---------------------------------------------------------------------------------------------
    // Consultas (reconciliador e /estado)
    // ---------------------------------------------------------------------------------------------

    /** O chunk tem rondas de STORE ou reparações ainda à espera de ACK. */
    synchronized boolean emCurso(String chunkId) {
        Rondas estado = rondas.get(chunkId);
        return estado != null && (!estado.concluido || !estado.reparacao.isEmpty());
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

    /** Número de STORE de reparação à espera de ACK (para /estado). */
    synchronized int reparacoesEmCurso() {
        int n = 0;
        for (Rondas estado : rondas.values()) {
            n += estado.reparacao.size();
        }
        return n;
    }
}
