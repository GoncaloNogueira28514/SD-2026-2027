package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * E2-04: Reconciler e Recovery sem rede. O "hub" guarda o que é publicado e simula as réplicas: responde
 * a FETCH com os bytes que cada réplica tem (que o teste pode corromper), a MANIFESTO? com o manifesto
 * de cada réplica e a INVENTARIO? com o inventário. Os ACK são entregues diretamente ao Replicador.
 */
class ReconcilerRecoveryTest {

    private static final long TIMEOUT_MS = 500;
    private static final long MB = 1 << 20;
    private static final SecureRandom RNG = new SecureRandom();

    @TempDir
    Path pasta;

    private final AtomicLong relogio = new AtomicLong(1_000_000);
    private final AtomicInteger r = new AtomicInteger(3);
    private final List<String> eventos = Collections.synchronizedList(new ArrayList<>());
    private final List<String> publicados = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Map<String, byte[]>> discos = new ConcurrentHashMap<>(); // réplica → chunkId → .bin
    private final Map<String, ChunkCrypto.Sealed> selos = new HashMap<>();
    private final Map<String, Long> quotas = new HashMap<>();
    private final Map<String, Wire.Manifesto> manifestos = new ConcurrentHashMap<>();
    private final Set<String> mudas = ConcurrentHashMap.newKeySet();
    private final Set<String> nonceErrado = ConcurrentHashMap.newKeySet();
    private final ExecutorService respostas = Executors.newCachedThreadPool();
    private ChunkCrypto crypto;
    private ScheduledExecutorService temporizador;
    private Path selados;
    private ReplicaRegistry registry;
    private Catalog catalogo;
    private Replicador replicador;
    private Desafios desafios;
    private Recovery recovery;
    private Reconciler reconciler;

    @BeforeEach
    void preparar() throws IOException {
        byte[] mk = new byte[32];
        RNG.nextBytes(mk);
        crypto = new ChunkCrypto(mk, 1);
        selados = Files.createDirectories(pasta.resolve("selados"));
        temporizador = Executors.newSingleThreadScheduledExecutor();
        registry = new ReplicaRegistry(this::evento, relogio::get, 6000, 10000);
        catalogo = Catalog.carregar(pasta.resolve("catalogo.txt"), pasta.resolve(".catalogo.tmp"), r::get, this::evento);
        Replicador.Publicador hub = (topico, mensagem) -> {
            publicados.add(topico + "|" + mensagem);
            simular(topico, mensagem);
            return 1;
        };
        replicador = new Replicador(registry, catalogo, hub, selados, temporizador, this::evento, r::get, TIMEOUT_MS, 3);
        desafios = Desafios.carregar(pasta.resolve("desafios.txt"), pasta.resolve(".desafios.tmp"));
        recovery = new Recovery(catalogo, registry, hub, crypto, this::evento, TIMEOUT_MS, () -> 1000);
        reconciler = new Reconciler(catalogo, registry, replicador, hub, crypto, desafios, recovery, selados,
                pasta.resolve("manifesto-versao.txt"), pasta.resolve(".manifesto-versao.tmp"), this::evento, r::get,
                relogio::get, 0);
    }

    @AfterEach
    void parar() {
        reconciler.parar();
        temporizador.shutdownNow();
        respostas.shutdownNow();
    }

    // ---------------------------------------------------------------------------------------------
    // Reconciler
    // ---------------------------------------------------------------------------------------------

    @Test
    void suspeitaNaoReparaMortaRepara() throws Exception {
        hb("a", "b", "c", "d");
        String id = novoChunk(1, 10, true, true);
        copia(id, "a", "b", "c");

        avancar(7000, "b", "c", "d"); // a SUSPEITA: a sua cópia continua a contar
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, registry.estado("a"));
        reconciler.repararSubreplicados();
        assertTrue(mensagens("STORE").isEmpty(), "uma réplica SUSPEITA não provoca reparações");

        avancar(4000, "b", "c", "d"); // a MORTA
        reconciler.repararSubreplicados();
        assertTrue(eventos.contains("SUBREPLICADO " + id + " 2/3"));
        assertEquals(List.of("tpf-r-d"), topicos(mensagens("STORE")));
        assertTrue(eventos.contains("REPARACAO " + id + ";lider;d"), "bytes lidos de selados/");

        replicador.onAck("d", "ACK;d;" + id + ";" + id); // o mesmo caminho dos ACK do E2-03
        assertEquals(Set.of("b", "c", "d"), catalogo.copiasNaoMortas(id, registry));
        publicados.clear();
        reconciler.repararSubreplicados();
        assertTrue(mensagens("STORE").isEmpty());
    }

    @Test
    void regressoRemoveOExcessoDaReplicaComMenosEspaco() throws Exception {
        quotas.putAll(Map.of("a", 8 * MB, "b", 2 * MB, "c", 4 * MB, "d", 6 * MB));
        hb("a", "b", "c", "d");
        String id = novoChunk(1, 40, true, true);
        copia(id, "a", "c", "d");
        avancar(11000, "b", "c", "d"); // a MORTA
        reconciler.repararSubreplicados();
        replicador.onAck("b", "ACK;b;" + id + ";" + id);
        assertEquals(Set.of("b", "c", "d"), catalogo.copiasNaoMortas(id, registry));

        // a regressa com a sua cópia antiga, que continua válida (o nome é o hash do conteúdo)
        reconciler.onInventario("a", new Wire.Inventario("a", Wire.PEDIDO_ESPONTANEO, List.of(id)));
        assertTrue(eventos.contains("REGRESSO a;chunks=1"));
        hb("a");
        reconciler.removerExcesso();
        assertTrue(eventos.contains("EXCESSO " + id + ";4/3"));
        assertTrue(publicados.contains("tpf-r-b|DELETE;" + id), "B tem menos espaço livre");
        assertEquals(Set.of("a", "c", "d"), catalogo.copias(id));
    }

    @Test
    void configRConvergeParaONovoValor() throws Exception {
        hb("a", "b", "c", "d");
        String id = novoChunk(1, 10, true, true);
        copia(id, "a", "b", "c");
        r.set(4);
        reconciler.repararSubreplicados();
        assertEquals(List.of("tpf-r-d"), topicos(mensagens("STORE")));
        replicador.onAck("d", "ACK;d;" + id + ";" + id);
        r.set(2);
        reconciler.removerExcesso();
        assertEquals(2, catalogo.copias(id).size());
        assertEquals(2, mensagens("DELETE").size());
    }

    @Test
    void inventarioApagaDesconhecidosERetiraOsEmFalta() throws Exception {
        hb("a", "b", "c");
        String id1 = novoChunk(1, 10, true, true);
        copia(id1, "a", "b", "c");
        String id2 = novoChunk(11, 20, true, true);
        copia(id2, "a");
        String desconhecido = "e".repeat(64);
        reconciler.onInventario("a", new Wire.Inventario("a", Wire.PEDIDO_ESPONTANEO, List.of(id1, desconhecido)));
        assertTrue(publicados.contains("tpf-r-a|DELETE;" + desconhecido));
        assertTrue(eventos.contains("EM-FALTA " + id2 + ";a"));
        assertTrue(catalogo.copias(id2).isEmpty());
        assertEquals(Set.of("a", "b", "c"), catalogo.copias(id1));
    }

    @Test
    void desafiosDePosseCertoEErrado() throws Exception {
        hb("a");
        String id = novoChunk(1, 10, true, true);
        copia(id, "a");
        byte[] bin = selos.get(id).ciphertext;
        desafios.gerar(id, bin, Wire.DESAFIOS_POR_CHUNK, Wire.DESAFIO_BYTES);

        reconciler.desafiarPosse();
        Wire.PedidoPosse p = Wire.PedidoPosse.decode(ultima("POSSE?"));
        byte[] trecho = Arrays.copyOfRange(bin, (int) p.inicio(), (int) p.inicio() + p.comprimento());
        reconciler.onPosse("a", new Wire.Posse("a", p.pedido(), Desafios.resposta(p.nonce(), trecho)));
        assertTrue(eventos.contains("POSSE " + id + " a ok"));
        assertEquals(Wire.DESAFIOS_POR_CHUNK - 1, desafios.restantes());

        reconciler.desafiarPosse();
        Wire.PedidoPosse p2 = Wire.PedidoPosse.decode(ultima("POSSE?"));
        assertFalse(p2.pedido().equals(p.pedido()));
        reconciler.onPosse("a", new Wire.Posse("a", p2.pedido(), "0".repeat(64)));
        assertTrue(eventos.contains("POSSE_FALHOU " + id + ";a;resposta-errada"));
        assertTrue(catalogo.copias(id).isEmpty(), "a cópia sai do catálogo e é reparada na ronda seguinte");
        assertTrue(publicados.contains("tpf-r-a|DELETE;" + id));
        assertEquals(Wire.DESAFIOS_POR_CHUNK - 2, Files.readAllLines(pasta.resolve("desafios.txt")).size(),
                "um desafio usado sai de desafios.txt");
    }

    @Test
    void desafioSemRespostaSoFalhaSeAReplicaContinuouAEnviarHeartbeats() throws Exception {
        hb("a");
        String id = novoChunk(1, 10, true, true);
        copia(id, "a");
        desafios.gerar(id, selos.get(id).ciphertext, Wire.DESAFIOS_POR_CHUNK, Wire.DESAFIO_BYTES);

        reconciler.desafiarPosse();               // a está parada: não responde nem envia HB
        relogio.addAndGet(Wire.ACK_TIMEOUT_MS + 1);
        reconciler.desafiarPosse();               // expira o 1.º desafio (e envia outro)
        assertTrue(eventos.stream().anyMatch(e -> e.startsWith("POSSE-INCONCLUSIVA " + id + ";a")));
        assertEquals(Set.of("a"), catalogo.copias(id), "indisponibilidade é com o detetor de falhas");

        relogio.addAndGet(1);
        hb("a");                                  // a funciona, mas não responde ao 2.º desafio
        relogio.addAndGet(Wire.ACK_TIMEOUT_MS);
        reconciler.desafiarPosse();
        assertTrue(eventos.contains("POSSE_FALHOU " + id + ";a;sem-resposta"));
        assertTrue(catalogo.copias(id).isEmpty());
    }

    @Test
    void verificacaoDeConteudoApanhaUmByteAlteradoEmRotacao() throws Exception {
        hb("a", "b", "c", "d");
        String id1 = novoChunk(1, 10, true, true);
        String id2 = novoChunk(11, 20, true, true);
        copia(id1, "a", "b", "c");
        copia(id2, "a", "b", "c");
        discos.get("b").get(id2)[2000] ^= 1; // um só byte: um desafio de posse dificilmente o apanha
        for (int ronda = 0; ronda < 6; ronda++) { // 6 cópias: em 6 rondas todas são lidas uma vez
            reconciler.verificarConteudo();
        }
        assertTrue(eventos.contains("INTEGRIDADE " + id2 + ";b;hash-difere"));
        assertTrue(eventos.contains("VERIFICACAO " + id2 + " b INTEGRIDADE"));
        assertEquals(1, eventos.stream().filter(e -> e.startsWith("INTEGRIDADE")).count());
        assertTrue(publicados.contains("tpf-r-b|DELETE;" + id2));
        reconciler.repararSubreplicados(); // e na ronda seguinte a cópia é reposta (em b, já limpa, ou em d)
        List<String> stores = topicos(mensagens("STORE"));
        assertEquals(1, stores.size());
        assertTrue(Set.of("tpf-r-b", "tpf-r-d").contains(stores.get(0)));
    }

    @Test
    void manifestoComVersaoCrescenteQueSoOLiderAbre() throws Exception {
        hb("a", "b");
        String id = novoChunk(1, 10, true, true);
        copia(id, "a");
        reconciler.publicarManifesto();
        List<String> enviados = mensagens("MANIFESTO");
        assertEquals(Set.of("tpf-r-a", "tpf-r-b"), new HashSet<>(topicos(enviados)));
        Wire.Manifesto m = Wire.Manifesto.decode(enviados.get(0).split("\\|", 2)[1]);
        assertEquals(1, m.versao());
        assertEquals(ChunkCrypto.sha256Hex(m.dados()), m.chunkId());
        Catalog lido = Catalog.deManifesto(crypto.open(new ChunkCrypto.Sealed(m.chunkId(), m.versaoChave(), m.salt(),
                m.nonce(), m.dados())));
        assertEquals(Set.of("a"), lido.copias(id));
        assertFalse(new String(m.dados(), StandardCharsets.ISO_8859_1).contains(id), "o catálogo vai cifrado");

        registry.onHeartbeat("a", 0, 64 * MB, 1); // a já guardou a v1; b ainda anuncia 0
        publicados.clear();
        reconciler.publicarManifesto();
        assertTrue(mensagens("MANIFESTO").size() == 1 && publicados.get(0).startsWith("tpf-r-b|"));
        assertTrue(eventos.contains("MANIFESTO-REENVIO 1;b"));

        catalogo.confirmar(id, "b"); // o catálogo mudou: nova versão
        reconciler.publicarManifesto();
        assertEquals(2, reconciler.versaoManifesto());
        assertEquals("2", Files.readString(pasta.resolve("manifesto-versao.txt")).strip());
    }

    @Test
    void chunkDuravelPublicaLogoUmManifesto() throws Exception {
        replicador.aoFicarDuravel(reconciler::pedirManifesto);
        hb("a", "b", "c");
        String id = novoChunk(1, 10, true, false);
        replicador.replicar(id, 1, 10, selos.get(id).ciphertext.length);
        replicador.onAck("a", "ACK;a;" + id + ";" + id);
        assertTrue(mensagens("MANIFESTO").isEmpty(), "1 ACK ainda não é DURAVEL");
        replicador.onAck("b", "ACK;b;" + id + ";" + id); // DURAVEL
        long fim = System.currentTimeMillis() + 3000;
        while (mensagens("MANIFESTO").isEmpty() && System.currentTimeMillis() < fim) {
            Thread.sleep(20);
        }
        assertEquals(3, mensagens("MANIFESTO").size(), "sem esperar pela ronda seguinte do reconciliador");
        Wire.Manifesto m = Wire.Manifesto.decode(ultima("MANIFESTO"));
        Catalog lido = Catalog.deManifesto(crypto.open(new ChunkCrypto.Sealed(m.chunkId(), m.versaoChave(), m.salt(),
                m.nonce(), m.dados())));
        assertEquals(Catalog.Estado.DURAVEL, lido.entrada(id).estado);
    }

    @Test
    void reparacaoPorFetchVerificadoQuandoSeladosNaoTem() throws Exception {
        hb("a", "b", "c", "d");
        String id = novoChunk(1, 10, false, true); // o líder já não tem o chunk em selados/
        copia(id, "a", "b", "c");
        avancar(11000, "b", "c", "d");
        reconciler.repararSubreplicados();
        assertTrue(publicados.stream().anyMatch(p -> p.startsWith("tpf-r-b|FETCH;")));
        assertTrue(eventos.contains("REPARACAO " + id + ";b;d"));
        Wire.Store store = Wire.Store.decode(ultima("STORE"));
        assertEquals(id, ChunkCrypto.sha256Hex(store.bin()));
    }

    // ---------------------------------------------------------------------------------------------
    // Recovery
    // ---------------------------------------------------------------------------------------------

    @Test
    void recuperarOrdenaFiltraEContornaUmaCopiaCorrompida() throws Exception {
        hb("a", "b", "c");
        String id1 = novoChunk(1, 3, false, true);
        String id2 = novoChunk(4, 6, false, true);
        copia(id1, "a", "b");
        copia(id2, "b", "c");
        discos.get("a").get(id1)[100] ^= 1; // um byte alterado na cópia de a

        Recovery.Resultado res = recovery.recuperarComDetalhe(2, 5);
        assertEquals(List.of(2L, 3L, 4L, 5L), res.registos().stream().map(Registo::lsn).toList());
        assertTrue(eventos.contains("INTEGRIDADE " + id1 + ";a;hash-difere"));
        assertEquals(List.of(id1 + "@a"), res.integridade());
        assertFalse(catalogo.copias(id1).contains("a"));
        assertTrue(publicados.contains("tpf-r-a|DELETE;" + id1));
        assertTrue(res.emFalta().isEmpty());
        assertTrue(Files.list(selados).findAny().isEmpty(), "não precisou de selados/");
    }

    @Test
    void semRespostaTentaASeguinteSemIntegridade() throws Exception {
        hb("a", "b");
        String id = novoChunk(1, 5, false, true);
        copia(id, "a", "b");
        mudas.add("a");
        assertEquals(5, recovery.recuperar(1, 5).size());
        assertTrue(eventos.contains("FETCH-SEM-RESPOSTA " + id + " a"));
        assertTrue(eventos.stream().noneMatch(e -> e.startsWith("INTEGRIDADE")));
    }

    @Test
    void cabecalhoAlteradoFalhaNaAutenticacao() throws Exception {
        hb("a", "b");
        String id = novoChunk(1, 5, false, true);
        copia(id, "a", "b");
        nonceErrado.add("a"); // o hash dos dados está certo, mas o aad (nonce) não
        assertEquals(5, recovery.recuperar(1, 5).size());
        assertTrue(eventos.contains("INTEGRIDADE " + id + ";a;autenticacao"));
    }

    @Test
    void semCopiaValidaIndicaOsLsnEmFalta() throws Exception {
        hb("a");
        String id = novoChunk(1, 5, false, true);
        copia(id, "a");
        mudas.add("a");
        Recovery.Resultado res = recovery.recuperarComDetalhe(1, 5);
        assertTrue(res.registos().isEmpty());
        assertEquals(Set.of(1L, 2L, 3L, 4L, 5L), res.emFalta());
    }

    @Test
    void recuperarTudoEscolheAVersaoMaisAltaQueAutentica() throws Exception {
        hb("a", "b", "c", "d");
        String id1 = novoChunk(1, 40, false, false);
        String id2 = novoChunk(41, 75, false, false);
        String id3 = novoChunk(76, 80, false, false); // selado depois do último manifesto
        guardar(id1, "a", "b", "c");
        guardar(id2, "b", "c", "d");
        guardar(id3, "d");
        Wire.Manifesto v1 = manifesto(1, Map.of(id1, new long[] {1, 40}));
        Wire.Manifesto v2 = manifesto(2, Map.of(id1, new long[] {1, 40}, id2, new long[] {41, 75}));
        byte[] lixo = new byte[4112];
        RNG.nextBytes(lixo);
        Wire.Manifesto forjado = new Wire.Manifesto(9, ChunkCrypto.sha256Hex(lixo), 1, new byte[32], new byte[12], lixo);
        Wire.Manifesto reetiquetado = new Wire.Manifesto(5, v1.chunkId(), 1, v1.salt(), v1.nonce(), v1.dados());
        manifestos.putAll(Map.of("a", v1, "b", v2, "c", forjado, "d", reetiquetado));

        reconciler.desativarInventario();
        List<Registo> escritos = new ArrayList<>();
        Recovery.ResultadoTotal res = recovery.recuperarTudo(reconciler, desafios, escritos::addAll, 300);

        assertEquals(2, res.versao());
        assertEquals("b", res.replicaManifesto());
        assertTrue(eventos.contains("MANIFESTO-IGNORADO 9;c;nao-autentica"));
        assertTrue(eventos.contains("MANIFESTO-IGNORADO 5;d;versao-adulterada(interna=1)"));
        assertTrue(eventos.contains("MANIFESTO-IGNORADO 1;a;antigo"));
        assertEquals(75, escritos.size());
        assertEquals(75, escritos.get(74).lsn());
        assertTrue(eventos.contains("RECUPERADO 1;75;75"));
        assertTrue(publicados.contains("tpf-r-d|DELETE;" + id3), "um chunk que o catálogo não conhece é apagado");
        assertTrue(Files.exists(pasta.resolve("catalogo.txt")));
        assertEquals(Set.of("b", "c", "d"), catalogo.copias(id2));
        assertEquals(2, reconciler.versaoManifesto(), "a versão seguinte será superior à recuperada");
        assertEquals(2 * Wire.DESAFIOS_POR_CHUNK, desafios.restantes());
    }

    // ---------------------------------------------------------------------------------------------
    // Réplicas simuladas e utilitários
    // ---------------------------------------------------------------------------------------------

    private void simular(String topico, String mensagem) {
        String tipo = Wire.tipo(mensagem);
        String replica = topico.startsWith("tpf-r-") ? topico.substring("tpf-r-".length()) : null;
        switch (tipo) {
            case "FETCH" -> {
                Wire.Fetch f = Wire.Fetch.decode(mensagem);
                byte[] bin = discos.getOrDefault(replica, Map.of()).get(f.chunkId());
                if (bin == null || mudas.contains(replica)) {
                    return;
                }
                ChunkCrypto.Sealed s = selos.get(f.chunkId());
                byte[] nonce = s.nonce.clone();
                if (nonceErrado.contains(replica)) {
                    nonce[0] ^= 1;
                }
                Wire.Data data = new Wire.Data(replica, f.pedido(), f.chunkId(), s.keyVersion, s.salt, nonce, bin.clone());
                respostas.execute(() -> recovery.onData(replica, data));
            }
            case "MANIFESTO?" -> manifestos.forEach((rep, m) -> respostas.execute(() -> recovery.onManifesto(rep, m)));
            case "INVENTARIO?" -> discos.forEach((rep, chunks) -> respostas.execute(() -> reconciler.onInventario(rep,
                    new Wire.Inventario(rep, Wire.PedidoInventario.decode(mensagem).pedido(), new ArrayList<>(chunks.keySet())))));
            default -> { }
        }
    }

    private void evento(String tipo, String detalhe) {
        eventos.add(tipo + " " + detalhe);
    }

    private void hb(String... ids) {
        for (String id : ids) {
            registry.onHeartbeat(id, 0, quotas.getOrDefault(id, 64 * MB));
        }
    }

    private void avancar(long ms, String... vivas) {
        relogio.addAndGet(ms);
        hb(vivas);
        registry.atualizarEstados();
    }

    /** Sela um chunk com os LSN de..ate; opcionalmente grava-o em selados/ e acrescenta-o ao catálogo. */
    private String novoChunk(long de, long ate, boolean emSelados, boolean noCatalogo) throws Exception {
        List<Registo> registos = new ArrayList<>();
        for (long lsn = de; lsn <= ate; lsn++) {
            registos.add(new Registo(lsn, lsn, "autor", "canal", "texto " + lsn));
        }
        ChunkCrypto.Sealed s = crypto.seal(new Chunk(registos).serializar(Wire.PAD_BYTES));
        selos.put(s.id, s);
        if (emSelados) {
            Base64.Encoder b64 = Base64.getEncoder();
            Files.writeString(selados.resolve(s.id + ".hdr"), s.keyVersion + ";" + b64.encodeToString(s.salt) + ";"
                    + b64.encodeToString(s.nonce) + "\n");
            Files.write(selados.resolve(s.id + ".bin"), s.ciphertext);
        }
        if (noCatalogo) {
            catalogo.adicionar(s.id, de, ate, s.ciphertext.length);
        }
        return s.id;
    }

    /** A réplica guarda o chunk e o catálogo regista a cópia (como depois de um ACK). */
    private void copia(String chunkId, String... replicas) {
        guardar(chunkId, replicas);
        for (String replica : replicas) {
            catalogo.confirmar(chunkId, replica);
        }
    }

    /** Só no "disco" das réplicas. */
    private void guardar(String chunkId, String... replicas) {
        for (String replica : replicas) {
            discos.computeIfAbsent(replica, k -> new ConcurrentHashMap<>()).put(chunkId, selos.get(chunkId).ciphertext.clone());
        }
    }

    /** Manifesto com a versão e os chunks indicados (cópias tal como estão nos "discos"). */
    private Wire.Manifesto manifesto(long versao, Map<String, long[]> chunks) throws IOException, GeneralSecurityException {
        Catalog c = Catalog.carregar(pasta.resolve("m" + versao + ".txt"), pasta.resolve(".m.tmp"), r::get, (t, d) -> { });
        for (Map.Entry<String, long[]> e : chunks.entrySet()) {
            c.adicionar(e.getKey(), e.getValue()[0], e.getValue()[1], selos.get(e.getKey()).ciphertext.length);
            discos.forEach((rep, d) -> {
                if (d.containsKey(e.getKey())) {
                    c.confirmar(e.getKey(), rep);
                }
            });
        }
        ChunkCrypto.Sealed s = crypto.seal(c.paraManifesto(versao));
        return new Wire.Manifesto(versao, s.id, s.keyVersion, s.salt, s.nonce, s.ciphertext);
    }

    private List<String> mensagens(String tipo) {
        List<String> lista = new ArrayList<>();
        synchronized (publicados) {
            for (String p : publicados) {
                if (Wire.tipo(p.split("\\|", 2)[1]).equals(tipo)) {
                    lista.add(p);
                }
            }
        }
        return lista;
    }

    private String ultima(String tipo) {
        List<String> lista = mensagens(tipo);
        assertNotNull(lista.isEmpty() ? null : lista, "nenhuma mensagem " + tipo);
        return lista.get(lista.size() - 1).split("\\|", 2)[1];
    }

    private static List<String> topicos(List<String> publicados) {
        return publicados.stream().map(p -> p.split("\\|", 2)[0]).toList();
    }
}
