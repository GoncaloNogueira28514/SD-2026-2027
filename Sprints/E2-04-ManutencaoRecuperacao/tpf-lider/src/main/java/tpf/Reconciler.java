package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

/**
 * Reconciliador: mantém as R cópias de cada chunk ao longo do tempo e replica o catálogo como manifesto.
 * ronda() corre a cada RECONCILIACAO_MS no seu próprio ScheduledExecutorService e faz, por esta ordem:
 *
 * <pre>
 * 1. repararSubreplicados  cópias em réplicas não MORTA &lt; R → SUBREPLICADO, fila (menos cópias primeiro),
 *                          até REPARACOES_POR_RONDA chunks: bytes de selados/ ou FETCH verificado,
 *                          destinos por reserveAndChoose (sem as que já o têm), STORE → REPARACAO
 * 2. removerExcesso        cópias &gt; R → EXCESSO, DELETE às réplicas com menos espaço livre → REMOVIDO
 * 3. desafiarPosse         um POSSE? por ronda, com um desafio pré-calculado nunca usado, a uma réplica
 *                          VIVA e a um chunk ao acaso; resposta errada ou ausente → POSSE_FALHOU, a cópia
 *                          sai do catálogo e é reparada na ronda seguinte
 * 3b. verificarConteudo    (acrescento do grupo) lê uma cópia inteira por ronda, em rotação, e confere o
 *                          hash e a tag; adulterada → INTEGRIDADE, sai do catálogo e é reparada
 * 4. publicarManifesto    catálogo alterado (ou MANIFESTO_MS sem publicar) → serializa, cifra, versão + 1,
 *                          MANIFESTO a todas as réplicas não MORTA; reenvia a versão atual a quem anuncia
 *                          uma mais antiga no HB
 * 5. pedirInventarios      (acrescento do grupo) a cada INVENTARIO_MS, INVENTARIO? dirigido a cada réplica
 *                          viva: deteta chunks apagados numa réplica que não falhou
 * </pre>
 *
 * <p>onInventario é chamado em cada INVENTARIO (espontâneo depois de uma ligação, ou resposta a INVENTARIO?):
 * acrescenta as cópias de chunks conhecidos que não estavam no catálogo, apaga (DELETE) os chunks que o
 * catálogo não conhece, retira as cópias que a réplica já não tem e regista REGRESSO se a réplica estava
 * MORTA.
 *
 * <p>Concorrência: ronda corre sempre na thread "reconciliador" e nunca se sobrepõe a si própria
 * (scheduleWithFixedDelay). onInventario e onPosse correm nas threads do WebSocket. Este objeto não tem um
 * monitor próprio a proteger o catálogo: lê sempre cópias (Catalog.entradas), e cada decisão que depende da
 * contagem de cópias é tomada dentro do monitor de quem a aplica — reparar no do Replicador (onde também se
 * processam os ACK) e escolherExcesso no do Catalog — para nunca agir sobre uma contagem que um ACK
 * concorrente já tornou falsa. O estado partilhado com as threads do WebSocket é atómico (o desafio
 * pendente, num AtomicReference) ou concorrente (os pedidos de INVENTARIO?, num ConcurrentHashMap). Nenhuma
 * espera por rede (FETCH) é feita com um monitor adquirido.
 */
final class Reconciler {

    private record DesafioPendente(String pedido, String chunkId, String replica, String esperado, long enviado,
                                   long prazo) {
    }

    private record PedidoInventario(String replica, Set<String> catalogoNoPedido, long criado) {
    }

    private record Bytes(String store, String origem) {
    }

    private record Falta(Catalog.EntradaCatalogo entrada, int copias) {
    }

    @FunctionalInterface
    private interface Passo {
        void correr() throws Exception;
    }

    private final Catalog catalogo;
    private final ReplicaRegistry registry;
    private final Replicador replicador;
    private final Replicador.Publicador hub;
    private final ChunkCrypto crypto;
    private final Desafios desafios;
    private final Recovery recovery;
    private final Path selados;
    private final Path ficheiroVersao;
    private final Path temporarioVersao;
    private final BiConsumer<String, String> evento;
    private final IntSupplier r;
    private final LongSupplier relogio;
    private final long gracaMs;
    private final ScheduledExecutorService executor;
    private final SecureRandom rng = new SecureRandom();
    private final AtomicLong contador = new AtomicLong();

    // Partilhado com as threads do WebSocket, do JDA e do arranque
    private final AtomicLong versao = new AtomicLong();            // última versão publicada (persistida)
    private final AtomicLong maiorVersaoVista = new AtomicLong();  // maior versão anunciada nos HB
    private final AtomicReference<DesafioPendente> pendente = new AtomicReference<>();
    private final Map<String, PedidoInventario> pedidosInventario = new ConcurrentHashMap<>();
    private final Map<String, Long> ultimoReenvio = new ConcurrentHashMap<>();
    private volatile boolean inventarioAtivo = true;
    private volatile String mensagemManifesto;

    // Só usados pela thread do reconciliador
    private volatile long inicio;
    private long geracaoPublicada = -1;
    private long ultimoManifesto;
    private long ultimoInventario;
    private final Map<String, Integer> subreplicadoRegistado = new HashMap<>();
    private final Set<String> semCopiaRegistado = new HashSet<>();
    private boolean adiamentoRegistado;
    private boolean desafiosEsgotadosRegistado;
    private long cursorVerificacao;

    /**
     * @param ficheiroVersao versão do último manifesto publicado (manifesto-versao.txt)
     * @param r              R atual (pode mudar com /config r)
     * @param relogio        relógio monotónico em ms
     * @param gracaMs        depois de iniciar, tempo durante o qual não se repara (as réplicas ainda estão a
     *                       voltar a ligar-se a um líder acabado de arrancar)
     */
    Reconciler(Catalog catalogo, ReplicaRegistry registry, Replicador replicador, Replicador.Publicador hub,
               ChunkCrypto crypto, Desafios desafios, Recovery recovery, Path selados, Path ficheiroVersao,
               Path temporarioVersao, BiConsumer<String, String> evento, IntSupplier r, LongSupplier relogio,
               long gracaMs) throws IOException {
        this.catalogo = catalogo;
        this.registry = registry;
        this.replicador = replicador;
        this.hub = hub;
        this.crypto = crypto;
        this.desafios = desafios;
        this.recovery = recovery;
        this.selados = selados;
        this.ficheiroVersao = ficheiroVersao;
        this.temporarioVersao = temporarioVersao;
        this.evento = evento;
        this.r = r;
        this.relogio = relogio;
        this.gracaMs = gracaMs;
        this.executor = Executors.newSingleThreadScheduledExecutor(tarefa -> {
            Thread thread = new Thread(tarefa, "reconciliador");
            thread.setDaemon(true);
            return thread;
        });
        Files.deleteIfExists(temporarioVersao);
        this.versao.set(lerVersao());
        this.inicio = relogio.getAsLong();
        this.ultimoInventario = inicio;
    }

    /** Começa as rondas, a cada RECONCILIACAO_MS. As reparações só começam passado gracaMs. */
    void iniciar() {
        inicio = relogio.getAsLong();
        ultimoInventario = inicio;
        executor.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
        evento.accept("RECONCILIADOR", "a cada " + Wire.RECONCILIACAO_MS + " ms;reparacoes a partir de " + gracaMs
                + " ms;manifesto v" + versao.get());
    }

    void parar() {
        executor.shutdownNow();
    }

    /**
     * Um chunk passou a DURAVEL: o manifesto é publicado já, na thread do reconciliador, e não só na ronda
     * seguinte. Até lá, uma recuperação total não conheceria o chunk (o INVENTARIO mostrá-lo-ia como
     * desconhecido e ele seria apagado), o que alargaria a janela de durabilidade em até RECONCILIACAO_MS.
     * Não bloqueia: pode ser chamado com monitores adquiridos (o do Replicador, no ACK).
     */
    void pedirManifesto() {
        if (!executor.isShutdown()) {
            executor.execute(() -> passo("manifesto", this::publicarManifesto));
        }
    }

    /** Uma ronda completa. Uma falha num passo fica registada como ERRO e não impede os seguintes. */
    void ronda() {
        passo("reparar", this::repararSubreplicados);
        passo("excesso", this::removerExcesso);
        passo("posse", this::desafiarPosse);
        passo("verificar", this::verificarConteudo);
        passo("manifesto", this::publicarManifesto);
        passo("inventario", this::pedirInventarios);
    }

    private void passo(String nome, Passo passo) {
        try {
            passo.correr();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            evento.accept("ERRO", "reconciliador;" + nome + ";causa=" + Registo.limpar(e.toString()));
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 1. Reparação dos chunks subreplicados
    // ---------------------------------------------------------------------------------------------

    void repararSubreplicados() throws IOException {
        if (relogio.getAsLong() - inicio < gracaMs) {
            if (!adiamentoRegistado) {
                evento.accept("RECONCILIADOR", "reparacoes adiadas nos primeiros " + gracaMs + " ms");
                adiamentoRegistado = true;
            }
            return;
        }
        int rAtual = r.getAsInt();
        PriorityQueue<Falta> fila = new PriorityQueue<>(Comparator.comparingInt(Falta::copias)
                .thenComparingLong(f -> f.entrada().lsnDe));
        Set<String> subreplicados = new HashSet<>();
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            // Primeiro o STORE pendente e só depois a contagem: o Replicador aplica o ACK ao catálogo antes de dar
            // a ronda por concluída, por isso, se aqui já não há nada pendente, a contagem seguinte inclui todos os
            // ACK. Pela ordem inversa, um ACK que chegasse entre as duas leituras dava um SUBREPLICADO falso.
            if (replicador.emCurso(e.chunkId)) {
                continue; // um STORE (da escrita ou de uma reparação) ainda espera o ACK
            }
            // SUSPEITA conta: uma réplica que reinicia ou perde a rede por pouco tempo não desencadeia reparações
            int n = catalogo.copiasNaoMortas(e.chunkId, registry).size();
            if (n >= rAtual) {
                continue;
            }
            subreplicados.add(e.chunkId);
            Integer anterior = subreplicadoRegistado.put(e.chunkId, n);
            if (anterior == null || anterior != n) {
                evento.accept("SUBREPLICADO", e.chunkId + " " + n + "/" + rAtual);
            }
            fila.add(new Falta(e, n));
        }
        subreplicadoRegistado.keySet().retainAll(subreplicados);
        semCopiaRegistado.retainAll(subreplicados);

        int reparados = 0;
        while (!fila.isEmpty() && reparados < Wire.REPARACOES_POR_RONDA) {
            Catalog.EntradaCatalogo e = fila.poll().entrada();
            if (!registry.haCandidatas(e.tamanho, catalogo.copias(e.chunkId))) {
                continue; // nenhuma réplica nova com espaço: o chunk fica subreplicado até haver
            }
            Bytes bytes = obterBytes(e);
            if (bytes == null) {
                continue;
            }
            List<String> destinos = replicador.reparar(e.chunkId, e.tamanho, bytes.store());
            for (String destino : destinos) {
                evento.accept("REPARACAO", e.chunkId + ";" + bytes.origem() + ";" + destino);
            }
            if (!destinos.isEmpty()) {
                reparados++;
            }
        }
    }

    /**
     * Os bytes do chunk para o STORE de reparação: de selados/ se lá estiverem (origem "lider"); senão, por
     * FETCH a uma réplica viva, com o hash verificado antes de decifrar e de os reenviar (origem = réplica).
     */
    private Bytes obterBytes(Catalog.EntradaCatalogo e) throws IOException {
        Path bin = selados.resolve(e.chunkId + ".bin");
        Path hdr = selados.resolve(e.chunkId + ".hdr");
        if (Files.exists(bin) && Files.exists(hdr)) {
            byte[] dados = Files.readAllBytes(bin);
            if (sha256(dados).equals(e.chunkId)) {
                return new Bytes(new Wire.Store(e.chunkId, Files.readAllBytes(hdr), dados).encode(), "lider");
            }
            evento.accept("ERRO", "selados;" + e.chunkId + ";o SHA-256 do .bin difere: a pedir a uma replica");
        }
        Recovery.Obtido obtido = recovery.pedirChunk(e.chunkId);
        if (obtido == null) {
            if (semCopiaRegistado.add(e.chunkId)) {
                evento.accept("ERRO", "reparacao;chunkId=" + e.chunkId + ";nenhuma copia valida acessivel");
            }
            return null;
        }
        ChunkCrypto.Sealed s = obtido.selado();
        Base64.Encoder b64 = Base64.getEncoder();
        String cabecalho = s.keyVersion + ";" + b64.encodeToString(s.salt) + ";" + b64.encodeToString(s.nonce) + "\n";
        return new Bytes(new Wire.Store(e.chunkId, cabecalho.getBytes(StandardCharsets.US_ASCII), s.ciphertext).encode(),
                obtido.replica());
    }

    // ---------------------------------------------------------------------------------------------
    // 2. Remoção das cópias em excesso
    // ---------------------------------------------------------------------------------------------

    void removerExcesso() {
        int rAtual = r.getAsInt();
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            if (replicador.emCurso(e.chunkId)) {
                continue;
            }
            List<String> vitimas = catalogo.escolherExcesso(e.chunkId, registry); // decide e retira atomicamente
            if (vitimas.isEmpty()) {
                continue;
            }
            evento.accept("EXCESSO", e.chunkId + ";" + (rAtual + vitimas.size()) + "/" + rAtual);
            for (String replica : vitimas) {
                hub.publish(Wire.topicoReplica(replica), new Wire.Delete(e.chunkId).encode());
                registry.descontar(replica, e.tamanho);
                evento.accept("REMOVIDO", e.chunkId + ";" + replica + ";excesso");
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 3. Desafios de posse
    // ---------------------------------------------------------------------------------------------

    void desafiarPosse() throws IOException {
        DesafioPendente atual = pendente.get();
        if (atual != null) {
            if (relogio.getAsLong() <= atual.prazo()) {
                return; // um desafio de cada vez
            }
            expirarPosse(atual.pedido());
        }
        Set<String> vivas = new HashSet<>(registry.vivas()); // SUSPEITA pode não responder a tempo: só VIVA
        List<String[]> pares = new ArrayList<>();
        for (String chunkId : desafios.chunksComDesafios()) {
            for (String replica : catalogo.copias(chunkId)) {
                if (vivas.contains(replica)) {
                    pares.add(new String[] {chunkId, replica});
                }
            }
        }
        if (pares.isEmpty()) {
            if (desafios.restantes() == 0 && !catalogo.entradas().isEmpty() && !desafiosEsgotadosRegistado) {
                evento.accept("DESAFIOS-ESGOTADOS", "todos os desafios pre-calculados foram usados");
                desafiosEsgotadosRegistado = true;
            }
            return;
        }
        desafiosEsgotadosRegistado = false;
        String[] par = pares.get(rng.nextInt(pares.size()));
        Desafios.Desafio d = desafios.usar(par[0]); // retirado de desafios.txt antes de ser enviado
        if (d == null) {
            return;
        }
        String pedido = "p" + contador.incrementAndGet();
        long agora = relogio.getAsLong();
        pendente.set(new DesafioPendente(pedido, par[0], par[1], d.esperado(), agora, agora + Wire.ACK_TIMEOUT_MS));
        hub.publish(Wire.topicoReplica(par[1]),
                new Wire.PedidoPosse(pedido, d.chunkId(), d.inicio(), d.comprimento(), d.nonce()).encode());
        evento.accept("POSSE?", par[0] + " " + par[1] + ";pedido=" + pedido + ";restantes=" + desafios.restantes());
        executor.schedule(() -> expirarPosse(pedido), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    /** POSSE;replica;pedido;resposta, já com o id autenticado da ligação. */
    void onPosse(String idLigacao, Wire.Posse posse) {
        DesafioPendente p = pendente.get();
        if (p == null || !p.pedido().equals(posse.pedido()) || !p.replica().equals(idLigacao)) {
            evento.accept("POSSE-IGNORADA", idLigacao + ";pedido=" + posse.pedido());
            return;
        }
        if (!pendente.compareAndSet(p, null)) {
            return; // o prazo expirou entretanto
        }
        boolean certa = MessageDigest.isEqual(p.esperado().getBytes(StandardCharsets.US_ASCII),
                posse.resposta().getBytes(StandardCharsets.US_ASCII));
        if (certa) { // mesmo atrasada, uma resposta certa prova que a réplica tem os bytes
            evento.accept("POSSE", p.chunkId() + " " + idLigacao + " ok"
                    + (relogio.getAsLong() > p.prazo() ? " (atrasada)" : ""));
        } else {
            falhouPosse(p, "resposta-errada");
        }
    }

    /**
     * Prazo de um desafio sem resposta. Se a réplica continuou a enviar heartbeats depois do desafio, está a
     * funcionar e não respondeu: POSSE_FALHOU. Se não enviou nenhum desde o desafio, está parada ou sem rede
     * (vai ficar SUSPEITA e talvez MORTA): isso é uma questão de disponibilidade, que é do detetor de falhas, e
     * não de posse — a cópia fica no catálogo (POSSE-INCONCLUSIVA). Sem esta distinção, uma réplica que só
     * reinicia ou perde a rede durante um desafio perdia a cópia e provocava uma reparação, ao contrário da
     * regra "uma réplica SUSPEITA não provoca reparações" (o ensaio da falha 4 mostrou-o).
     */
    private void expirarPosse(String pedido) {
        DesafioPendente p = pendente.get();
        if (p != null && p.pedido().equals(pedido) && pendente.compareAndSet(p, null)) {
            if (registry.instanteUltimoHb(p.replica()) > p.enviado()) {
                falhouPosse(p, "sem-resposta");
            } else {
                evento.accept("POSSE-INCONCLUSIVA", p.chunkId() + ";" + p.replica()
                        + ";sem HB desde o desafio (indisponivel: decide o detetor de falhas)");
            }
        }
    }

    /** POSSE_FALHOU: a cópia sai do catálogo (é reparada na ronda seguinte) e é apagada da réplica. */
    private void falhouPosse(DesafioPendente p, String motivo) {
        evento.accept("POSSE_FALHOU", p.chunkId() + ";" + p.replica() + ";" + motivo);
        if (catalogo.removerReplica(p.chunkId(), p.replica())) {
            hub.publish(Wire.topicoReplica(p.replica()), new Wire.Delete(p.chunkId()).encode());
            Catalog.EntradaCatalogo e = catalogo.entrada(p.chunkId());
            if (e != null) {
                registry.descontar(p.replica(), e.tamanho);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 3b. Verificação de conteúdo (acrescento do grupo)
    // ---------------------------------------------------------------------------------------------

    /**
     * Lê por inteiro VERIFICACOES_POR_RONDA cópias por ronda, em rotação por todas as cópias de réplicas VIVA
     * (pela ordem do catálogo), e confere-as pelo hash e pela tag GCM (Recovery.verificarCopia). Cada cópia é
     * verificada pelo menos uma vez a cada N rondas, sendo N o número de cópias. Complementa os desafios de
     * posse: esses são baratos mas só cobrem 8 × 1 KB de cada chunk, e por isso quase nunca apanham um único
     * byte alterado; esta verificação apanha qualquer alteração, ao custo de transferir um chunk por ronda.
     */
    void verificarConteudo() {
        if (Wire.VERIFICACOES_POR_RONDA == 0) {
            return;
        }
        Set<String> vivas = new HashSet<>(registry.vivas());
        List<String[]> copias = new ArrayList<>();
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            for (String replica : e.replicas) {
                if (vivas.contains(replica)) {
                    copias.add(new String[] {e.chunkId, replica});
                }
            }
        }
        for (int i = 0; i < Wire.VERIFICACOES_POR_RONDA && !copias.isEmpty() && i < copias.size(); i++) {
            String[] c = copias.get(Math.floorMod(cursorVerificacao++, copias.size()));
            if (replicador.emCurso(c[0])) {
                continue;
            }
            Recovery.Verificacao v = recovery.verificarCopia(c[0], c[1]);
            if (v != Recovery.Verificacao.OK) {
                evento.accept("VERIFICACAO", c[0] + " " + c[1] + " " + v);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 4. Manifesto
    // ---------------------------------------------------------------------------------------------

    void publicarManifesto() throws IOException, GeneralSecurityException {
        long agora = relogio.getAsLong();
        long geracao = catalogo.geracao();
        boolean mudou = geracao != geracaoPublicada;
        boolean vencido = mensagemManifesto == null || agora - ultimoManifesto >= Wire.MANIFESTO_MS;
        int chunks = catalogo.entradas().size();
        if (chunks == 0 && mensagemManifesto == null) {
            return; // ainda não há nada a proteger
        }
        if (!mudou && !vencido) {
            reenviarAtrasadas(agora);
            return;
        }
        long v = Math.max(versao.get(), maiorVersaoVista.get()) + 1;
        ChunkCrypto.Sealed s = crypto.seal(catalogo.paraManifesto(v)); // mesmo HKDF, AES-256-GCM e aad dos chunks
        gravarVersao(v); // antes de enviar: uma versão nunca é usada para dois conteúdos diferentes
        versao.set(v);
        String mensagem = new Wire.Manifesto(v, s.id, s.keyVersion, s.salt, s.nonce, s.ciphertext).encode();
        mensagemManifesto = mensagem;
        int enviadas = 0;
        for (String id : registry.naoMortas()) {
            enviadas += hub.publish(Wire.topicoReplica(id), mensagem);
        }
        geracaoPublicada = geracao;
        ultimoManifesto = agora;
        evento.accept("MANIFESTO", v + ";replicas=" + enviadas + ";chunks=" + chunks + ";bytes=" + s.ciphertext.length
                + (mudou ? "" : ";periodico"));
    }

    /** Volta a enviar a versão atual às réplicas vivas que ainda anunciam uma mais antiga no HB. */
    private void reenviarAtrasadas(long agora) {
        String mensagem = mensagemManifesto;
        long v = versao.get();
        if (mensagem == null) {
            return;
        }
        for (String id : registry.vivas()) {
            if (registry.versaoManifesto(id) >= v) {
                continue;
            }
            Long ultimo = ultimoReenvio.get(id);
            if (ultimo != null && agora - ultimo < Wire.RECONCILIACAO_MS) {
                continue;
            }
            hub.publish(Wire.topicoReplica(id), mensagem);
            ultimoReenvio.put(id, agora);
            evento.accept("MANIFESTO-REENVIO", v + ";" + id);
        }
    }

    /** Versão anunciada no HB de uma réplica: a próxima publicada tem de ser maior, ou seria rejeitada. */
    void observarVersao(long anunciada) {
        if (anunciada > 0 && anunciada < Long.MAX_VALUE / 2) {
            maiorVersaoVista.accumulateAndGet(anunciada, Math::max);
        }
    }

    /** Recuperação total: a versão seguinte tem de ser superior à mais alta recuperada. */
    void definirVersaoMinima(long v) throws IOException {
        maiorVersaoVista.accumulateAndGet(v, Math::max);
        long nova = versao.accumulateAndGet(v, Math::max);
        gravarVersao(nova);
    }

    long versaoManifesto() {
        return versao.get();
    }

    // ---------------------------------------------------------------------------------------------
    // 5. Anti-entropia: INVENTARIO? periódico e onInventario
    // ---------------------------------------------------------------------------------------------

    void pedirInventarios() {
        long agora = relogio.getAsLong();
        if (agora - ultimoInventario < Wire.INVENTARIO_MS) {
            return;
        }
        ultimoInventario = agora;
        pedidosInventario.values().removeIf(p -> agora - p.criado() > 2 * Wire.INVENTARIO_MS);
        for (String id : registry.vivas()) {
            String pedido = "i" + contador.incrementAndGet();
            // o que o catálogo diz que a réplica tem no momento do pedido: só isso pode estar "em falta",
            // e não um chunk cujo ACK chegue depois de a réplica ter respondido
            pedidosInventario.put(pedido, new PedidoInventario(id, catalogo.chunksDe(id), agora));
            hub.publish(Wire.topicoReplica(id), new Wire.PedidoInventario(pedido).encode());
        }
    }

    /** Recuperação total em curso: os INVENTARIO são ignorados até o catálogo ser reconstruído. */
    void desativarInventario() {
        inventarioAtivo = false;
    }

    void ativarInventario() {
        inventarioAtivo = true;
    }

    /** INVENTARIO de uma réplica, já com o id autenticado da ligação. */
    void onInventario(String idLigacao, Wire.Inventario inventario) {
        if (!inventarioAtivo) {
            evento.accept("INVENTARIO", idLigacao + " " + inventario.chunkIds().size()
                    + " chunks;ignorado (recuperacao total em curso)");
            return;
        }
        PedidoInventario pedido = pedidosInventario.remove(inventario.pedido());
        if (pedido != null && !pedido.replica().equals(idLigacao)) {
            pedido = null;
        }
        Set<String> tem = new LinkedHashSet<>(inventario.chunkIds());
        if (registry.estado(idLigacao) == HeartbeatMonitor.Estado.MORTA
                && (registry.jaEsteveViva(idLigacao) || !tem.isEmpty() || !catalogo.chunksDe(idLigacao).isEmpty())) {
            evento.accept("REGRESSO", idLigacao + ";chunks=" + tem.size());
        }
        Set<String> referencia = pedido != null ? pedido.catalogoNoPedido() : catalogo.chunksDe(idLigacao);
        int novas = 0;
        int desconhecidos = 0;
        int emFalta = 0;
        for (String chunkId : tem) {
            if (catalogo.contem(chunkId)) {
                if (catalogo.adicionarReplica(chunkId, idLigacao)) {
                    novas++; // volta a contar; se ficar em excesso, a ronda seguinte remove-o
                }
            } else {
                hub.publish(Wire.topicoReplica(idLigacao), new Wire.Delete(chunkId).encode());
                evento.accept("REMOVIDO", chunkId + ";" + idLigacao + ";desconhecido");
                desconhecidos++;
            }
        }
        for (String chunkId : referencia) {
            if (!tem.contains(chunkId) && catalogo.removerReplica(chunkId, idLigacao)) {
                evento.accept("EM-FALTA", chunkId + ";" + idLigacao);
                emFalta++;
            }
        }
        evento.accept("INVENTARIO", idLigacao + " " + tem.size() + " chunks;pedido=" + inventario.pedido()
                + ";novas-copias=" + novas + ";desconhecidos=" + desconhecidos + ";em-falta=" + emFalta);
    }

    // ---------------------------------------------------------------------------------------------
    // Versão do manifesto, persistida em manifesto-versao.txt
    // ---------------------------------------------------------------------------------------------

    private long lerVersao() throws IOException {
        if (!Files.exists(ficheiroVersao)) {
            return 0;
        }
        String texto = Files.readString(ficheiroVersao, StandardCharsets.US_ASCII).strip();
        try {
            return texto.isEmpty() ? 0 : Long.parseLong(texto);
        } catch (NumberFormatException e) {
            throw new IllegalStateException(ficheiroVersao + " não tem um número: " + texto);
        }
    }

    private synchronized void gravarVersao(long v) throws IOException {
        try (FileChannel c = FileChannel.open(temporarioVersao,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap((v + "\n").getBytes(StandardCharsets.US_ASCII));
            while (buffer.hasRemaining()) {
                c.write(buffer);
            }
            c.force(true);
        }
        Files.move(temporarioVersao, ficheiroVersao, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static String sha256(byte[] dados) {
        try {
            return ChunkCrypto.sha256Hex(dados);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("o JDK não tem SHA-256", e);
        }
    }
}
