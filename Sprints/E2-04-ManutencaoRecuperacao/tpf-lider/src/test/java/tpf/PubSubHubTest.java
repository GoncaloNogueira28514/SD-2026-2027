package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * PubSubHub de ponta a ponta, com clientes java.net.http.WebSocket (os mesmos da réplica): registo com
 * token, desafio-resposta Ed25519, tokens reutilizados ou expirados, PROVA repetida ou com outra chave,
 * mensagens fora de ordem, tópicos proibidos, encaminhamento e /replica-remover.
 */
class PubSubHubTest {

    private static final long VALIDADE_MS = 600_000;

    @TempDir
    Path pasta;

    private final AtomicLong relogio = new AtomicLong(1_000_000);
    private final List<String> entregues = Collections.synchronizedList(new ArrayList<>());
    private final List<String> registadas = Collections.synchronizedList(new ArrayList<>());
    private final List<String> eventos = Collections.synchronizedList(new ArrayList<>());
    private PubSubHub hub;
    private int porto;

    @BeforeEach
    void arrancar() throws Exception {
        try (ServerSocket livre = new ServerSocket(0)) {
            porto = livre.getLocalPort();
        }
        hub = new PubSubHub(porto, pasta.resolve("replicas.txt"), pasta.resolve(".replicas.tmp"),
                (id, m) -> entregues.add(id + "|" + m), registadas::add, (t, d) -> eventos.add(t + " " + d),
                relogio::get, VALIDADE_MS);
        hub.iniciar();
    }

    @AfterEach
    void parar() throws InterruptedException {
        hub.stop(1000);
    }

    // ---------------------------------------------------------------------------------------------

    @Test
    void registoComTokenEReligacaoSoComOla() throws Exception {
        KeyPair chaves = novasChaves();
        String token = hub.gerarToken();
        Cliente c = autenticar("r1", chaves, token);
        assertTrue(c.aberto());
        assertEquals(List.of("r1"), registadas);
        assertEquals(List.of("r1;" + publicaB64(chaves)), Files.readAllLines(pasta.resolve("replicas.txt")));
        assertFalse(Files.exists(pasta.resolve(".replicas.tmp")));
        assertFalse(hub.tokens.containsKey(token), "o token foi consumido");

        Cliente d = autenticar("r1", chaves, null); // ligação seguinte: só OLA;<id>
        assertTrue(d.aberto());
        assertEquals(PubSubHub.FECHO_SUBSTITUIDA, c.codigoFecho(), "a ligação antiga é substituída");
    }

    @Test
    void tokenReutilizadoERecusado() throws Exception {
        String token = hub.gerarToken();
        autenticar("r1", novasChaves(), token);
        Cliente c = ligar();
        c.enviar("OLA;r2;" + publicaB64(novasChaves()) + ";" + token);
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, c.codigoFecho());
        assertFalse(hub.registada("r2"));
    }

    @Test
    void tokenExpiradoERecusado() throws Exception {
        String token = hub.gerarToken();
        relogio.addAndGet(VALIDADE_MS); // passaram exatamente 10 minutos
        Cliente c = ligar();
        c.enviar("OLA;r1;" + publicaB64(novasChaves()) + ";" + token);
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, c.codigoFecho());
        assertFalse(hub.registada("r1"));
    }

    @Test
    void tokenInventadoERecusado() throws Exception {
        Cliente c = ligar();
        c.enviar("OLA;r1;" + publicaB64(novasChaves()) + ";naoexiste");
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, c.codigoFecho());
    }

    @Test
    void provaComOutraChaveNaoRegistaNemConsomeOToken() throws Exception {
        KeyPair chaves = novasChaves();
        String token = hub.gerarToken();
        Cliente c = ligar();
        c.enviar("OLA;r1;" + publicaB64(chaves) + ";" + token);
        String nonce = desafio(c);
        c.enviar("PROVA;r1;" + assinar(novasChaves().getPrivate(), "r1", nonce));
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, c.codigoFecho());
        assertFalse(hub.registada("r1"));
        assertFalse(Files.exists(pasta.resolve("replicas.txt")));

        assertTrue(autenticar("r1", chaves, token).aberto(), "o token continua válido para a PROVA certa");
    }

    @Test
    void provaParaOutroIdERecusada() throws Exception {
        KeyPair chaves = novasChaves();
        autenticar("r1", chaves, hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1");
        String nonce = desafio(c);
        c.enviar("PROVA;r1;" + assinar(chaves.getPrivate(), "r2", nonce)); // assinou outro id
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, c.codigoFecho());
    }

    @Test
    void provaRepetidaDeOutraLigacaoERecusada() throws Exception {
        KeyPair chaves = novasChaves();
        autenticar("r1", chaves, hub.gerarToken());

        Cliente a = ligar();
        a.enviar("OLA;r1");
        String provaA = "PROVA;r1;" + assinar(chaves.getPrivate(), "r1", desafio(a));
        a.enviar(provaA);
        assertEquals("OK;r1", a.receber());

        Cliente b = ligar();
        b.enviar("OLA;r1");
        desafio(b); // nonce novo: a PROVA de a não serve
        b.enviar(provaA);
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, b.codigoFecho());
    }

    @Test
    void idRegistadoComOutraChaveERecusado() throws Exception {
        autenticar("r1", novasChaves(), hub.gerarToken());
        Cliente c = ligar();
        c.enviar("OLA;r1;" + publicaB64(novasChaves()) + ";" + hub.gerarToken());
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, c.codigoFecho());
    }

    @Test
    void mensagensForaDeOrdemFechamALigacao() throws Exception {
        Cliente antesDoOla = ligar();
        antesDoOla.enviar("SUB;tpf-ctl");
        assertEquals(PubSubHub.FECHO_PROTOCOLO, antesDoOla.codigoFecho());

        KeyPair chaves = novasChaves();
        autenticar("r1", chaves, hub.gerarToken());
        Cliente antesDaProva = ligar();
        antesDaProva.enviar("OLA;r1");
        desafio(antesDaProva);
        antesDaProva.enviar("PUB;tpf-lider;HB;r1;0;1");
        assertEquals(PubSubHub.FECHO_PROTOCOLO, antesDaProva.codigoFecho());

        Cliente segundoOla = autenticar("r1", chaves, null);
        segundoOla.enviar("OLA;r1");
        assertEquals(PubSubHub.FECHO_PROTOCOLO, segundoOla.codigoFecho());
        assertTrue(entregues.isEmpty());
        assertTrue(eventos.stream().anyMatch(e -> e.startsWith("ERRO hub;")));
    }

    @Test
    void topicosDeOutraReplicaSaoProibidos() throws Exception {
        KeyPair chaves = novasChaves();
        Cliente sub = autenticar("r1", chaves, hub.gerarToken());
        sub.enviar("SUB;tpf-r-r2");
        assertEquals(PubSubHub.FECHO_PROIBIDO, sub.codigoFecho());

        Cliente pub = autenticar("r1", chaves, null);
        pub.enviar("PUB;tpf-r-r2;STORE;x");
        assertEquals(PubSubHub.FECHO_PROIBIDO, pub.codigoFecho());
    }

    @Test
    void publishSoChegaAosSubscritoresEOLiderRecebeOIdAutenticado() throws Exception {
        Cliente r1 = autenticar("r1", novasChaves(), hub.gerarToken());
        Cliente r2 = autenticar("r2", novasChaves(), hub.gerarToken());
        for (Cliente c : List.of(r1, r2)) {
            c.enviar("SUB;" + Wire.topicoReplica(c.id));
            c.enviar("SUB;" + Wire.TOPICO_CTL);
        }
        esperar(() -> hub.subscricoes.getOrDefault(Wire.TOPICO_CTL, java.util.Set.of()).size() == 2);
        esperar(() -> hub.subscricoes.containsKey("tpf-r-r1") && hub.subscricoes.containsKey("tpf-r-r2"));

        assertEquals(1, hub.publish("tpf-r-r1", "STORE;abc"));
        assertEquals("PUB;tpf-r-r1;STORE;abc", r1.receber());
        assertEquals(2, hub.publish(Wire.TOPICO_CTL, "PING"));
        assertEquals("PUB;tpf-ctl;PING", r1.receber());
        assertEquals("PUB;tpf-ctl;PING", r2.receber(), "r2 não recebeu o STORE de r1");
        assertEquals(0, hub.publish("tpf-r-r9", "STORE;x"));

        r2.enviar("PUB;tpf-lider;ACK;r1;c;c"); // r2 a fingir ser r1: o líder vê o id da ligação, r2
        esperar(() -> !entregues.isEmpty());
        assertEquals("r2|ACK;r1;c;c", entregues.get(0));
    }

    @Test
    void removerReplicaRevogaAChaveEFechaALigacao() throws Exception {
        KeyPair chaves = novasChaves();
        Cliente c = autenticar("r1", chaves, hub.gerarToken());
        assertTrue(hub.removerReplica("r1"));
        assertEquals(PubSubHub.FECHO_REMOVIDA, c.codigoFecho());
        assertEquals(List.of(), Files.readAllLines(pasta.resolve("replicas.txt")));
        assertFalse(hub.removerReplica("r1"));

        Cliente d = ligar();
        d.enviar("OLA;r1");
        assertEquals(PubSubHub.FECHO_AUTENTICACAO, d.codigoFecho());
    }

    // ---------------------------------------------------------------------------------------------
    // Cliente de teste
    // ---------------------------------------------------------------------------------------------

    /** Faz OLA (com chave e token se token != null), responde ao DESAFIO e espera o OK. */
    private Cliente autenticar(String id, KeyPair chaves, String token) throws Exception {
        Cliente c = ligar();
        c.id = id;
        c.enviar(token == null ? "OLA;" + id : "OLA;" + id + ";" + publicaB64(chaves) + ";" + token);
        c.enviar("PROVA;" + id + ";" + assinar(chaves.getPrivate(), id, desafio(c)));
        assertEquals("OK;" + id, c.receber());
        return c;
    }

    private Cliente ligar() {
        Cliente c = new Cliente();
        c.ws = HttpClient.newHttpClient().newWebSocketBuilder()
                .buildAsync(URI.create("ws://localhost:" + porto), c).join();
        return c;
    }

    private static String desafio(Cliente c) throws InterruptedException {
        String m = c.receber();
        assertTrue(m != null && m.startsWith("DESAFIO;"), "esperado DESAFIO, recebido " + m);
        return m.substring("DESAFIO;".length());
    }

    private static KeyPair novasChaves() throws GeneralSecurityException {
        return KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
    }

    private static String publicaB64(KeyPair chaves) {
        return Base64.getEncoder().encodeToString(chaves.getPublic().getEncoded());
    }

    private static String assinar(PrivateKey chave, String id, String nonceB64) throws GeneralSecurityException {
        Signature s = Signature.getInstance("Ed25519");
        s.initSign(chave);
        s.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(s.sign());
    }

    private static void esperar(BooleanSupplier condicao) throws InterruptedException {
        long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condicao.getAsBoolean()) {
            assertTrue(System.nanoTime() < limite, "condição não satisfeita em 5 s");
            Thread.sleep(10);
        }
    }

    private static final class Cliente implements WebSocket.Listener {
        final BlockingQueue<String> recebidas = new LinkedBlockingQueue<>();
        final CompletableFuture<Integer> fecho = new CompletableFuture<>();
        final StringBuilder parcial = new StringBuilder();
        WebSocket ws;
        String id;

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence dados, boolean ultimo) {
            parcial.append(dados);
            if (ultimo) {
                recebidas.add(parcial.toString());
                parcial.setLength(0);
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int codigo, String motivo) {
            fecho.complete(codigo);
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable erro) {
            fecho.complete(-1);
        }

        void enviar(String texto) {
            ws.sendText(texto, true).join();
        }

        String receber() throws InterruptedException {
            return recebidas.poll(5, TimeUnit.SECONDS);
        }

        int codigoFecho() throws Exception {
            return fecho.get(5, TimeUnit.SECONDS);
        }

        boolean aberto() throws InterruptedException {
            Thread.sleep(100); // dá tempo a um eventual fecho
            return !fecho.isDone();
        }
    }
}
