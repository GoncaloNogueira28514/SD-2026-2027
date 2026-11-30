package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Escrita replicada com R = 3 e W_MIN = 2, sem rede: o Publicador só guarda os STORE e os ACK são
 * entregues diretamente ao Replicador, como faria o PubSubHub.
 */
class ReplicadorTest {

    private static final long ACK_TIMEOUT_MS = 300;
    private static final SecureRandom RNG = new SecureRandom();

    @TempDir
    Path pasta;

    private final AtomicLong relogio = new AtomicLong(1_000_000);
    private final List<String> eventos = Collections.synchronizedList(new ArrayList<>());
    private final List<String> publicados = Collections.synchronizedList(new ArrayList<>());
    private ScheduledExecutorService temporizador;
    private ReplicaRegistry registry;
    private Catalog catalogo;
    private Replicador replicador;
    private Path selados;

    @BeforeEach
    void preparar() throws IOException {
        selados = Files.createDirectories(pasta.resolve("selados"));
        temporizador = Executors.newSingleThreadScheduledExecutor();
        registry = new ReplicaRegistry((t, d) -> eventos.add(t + " " + d), relogio::get, 6000, 10000);
        catalogo = Catalog.carregar(pasta.resolve("catalogo.txt"), pasta.resolve(".catalogo.tmp"), 3,
                (t, d) -> eventos.add(t + " " + d));
        replicador = new Replicador(registry, catalogo, (topico, m) -> {
            publicados.add(topico + "|" + m);
            return 1;
        }, selados, temporizador, (t, d) -> eventos.add(t + " " + d), 3, ACK_TIMEOUT_MS, 3);
    }

    @AfterEach
    void parar() {
        temporizador.shutdownNow();
    }

    @Test
    void tresCopiasDistintasEDuravelAoSegundoAck() throws Exception {
        replicas("a", "b", "c", "d");
        String id = chunk(4112);
        replicador.replicar(id, 1, 9, 4112);

        List<String> destinos = destinos(id);
        assertEquals(3, destinos.size());
        assertEquals(3, new HashSet<>(destinos).size(), "R réplicas distintas");
        String store = publicados.get(0).split("\\|", 2)[1];
        assertEquals("STORE;" + id + ";" + b64(selados.resolve(id + ".hdr")) + ";" + b64(selados.resolve(id + ".bin")), store);
        assertEquals(Catalog.Estado.SELADO, catalogo.entrada(id).estado);

        ack(destinos.get(0), id);
        assertEquals(Catalog.Estado.SELADO, catalogo.entrada(id).estado, "1 ACK não chega: W_MIN = 2");
        ack(destinos.get(1), id);
        assertEquals(Catalog.Estado.DURAVEL, catalogo.entrada(id).estado);
        assertTrue(eventos.contains("DURAVEL " + id));
        ack(destinos.get(2), id);
        assertTrue(eventos.contains("REPLICADO " + id + " 3/3"));
        assertEquals(Set.copyOf(destinos), catalogo.copias(id));
        for (String r : destinos) {
            assertEquals(0, registry.reservados(r), "a reserva passou a usados");
        }

        Thread.sleep(ACK_TIMEOUT_MS + 200);
        assertTrue(eventos.stream().noneMatch(e -> e.startsWith("RONDA")), "concluído: sem novas rondas");
    }

    @Test
    void acksComHashErradoOutroIdOuSemStoreSaoRejeitados() throws Exception {
        replicas("a", "b", "c");
        String id = chunk(4112);
        replicador.replicar(id, 1, 9, 4112);

        replicador.onAck("a", "ACK;a;" + id + ";" + "0".repeat(64));
        replicador.onAck("a", "ACK;b;" + id + ";" + id);   // a ligação é de a, a mensagem diz b
        replicador.onAck("x", "ACK;x;" + id + ";" + id);   // x nunca recebeu o STORE
        replicador.onAck("a", "ACK;a;" + "f".repeat(64) + ";" + "f".repeat(64)); // chunk que não existe

        assertTrue(eventos.contains("ACK-REJEITADO " + id + " a hash-difere"));
        assertTrue(eventos.contains("ACK-REJEITADO " + id + " a id-difere(b)"));
        assertTrue(eventos.contains("ACK-REJEITADO " + id + " x sem-store"));
        assertTrue(eventos.contains("ACK-REJEITADO " + "f".repeat(64) + " a sem-store"));
        assertTrue(catalogo.copias(id).isEmpty());
        assertEquals(Catalog.Estado.SELADO, catalogo.entrada(id).estado);
    }

    /** Experiência 8: uma réplica não confirma; a ronda seguinte põe a 3.ª cópia na 4.ª réplica. */
    @Test
    void novaRondaExcluiAsReplicasJaTentadas() throws Exception {
        replicas("a", "b", "c", "d");
        String id = chunk(4112);
        replicador.replicar(id, 1, 9, 4112);
        List<String> primeira = destinos(id);
        String falhada = primeira.get(2);
        replicador.onAck(falhada, "ACK;" + falhada + ";" + id + ";" + "0".repeat(64)); // hash errado
        ack(primeira.get(0), id);
        ack(primeira.get(1), id);
        assertEquals(Catalog.Estado.DURAVEL, catalogo.entrada(id).estado);

        esperar(() -> destinos(id).size() == 4); // a ronda 2 já publicou o STORE
        assertTrue(eventos.contains("RONDA " + id + " 2"));
        assertTrue(eventos.contains("SEM-ACK " + id + " " + falhada));
        assertEquals(0, registry.reservados(falhada), "a reserva da réplica sem ACK foi libertada");
        List<String> todos = destinos(id);
        assertEquals(4, todos.size());
        String quarta = todos.get(3);
        assertFalse(primeira.contains(quarta), "a nova ronda exclui as já tentadas");

        ack(quarta, id);
        assertTrue(eventos.contains("REPLICADO " + id + " 3/3"));
        assertEquals(Set.of(primeira.get(0), primeira.get(1), quarta), catalogo.copias(id));
    }

    /** Experiência 6: com 2 réplicas, DURAVEL e subreplicado; com 1, SELADO e subreplicado. */
    @Test
    void comDuasReplicasFicaDuravelESubreplicado() throws Exception {
        replicas("a", "b");
        String id = chunk(4112);
        replicador.replicar(id, 1, 9, 4112);
        assertTrue(eventos.contains("SUBREPLICADO " + id + " 2/3"));
        ack("a", id);
        ack("b", id);
        assertEquals(Catalog.Estado.DURAVEL, catalogo.entrada(id).estado);
        assertEquals(new Catalog.Totais(1, 0, 1, 1), catalogo.totais());
        esperar(() -> eventos.contains("SUBREPLICADO " + id + " 2/3 (fim das 3 rondas)"));
        assertEquals(2, destinos(id).size(), "não há mais réplicas para tentar");
    }

    @Test
    void comUmaReplicaFicaSelado() throws Exception {
        replicas("a");
        String id = chunk(4112);
        replicador.replicar(id, 1, 9, 4112);
        assertTrue(eventos.contains("SUBREPLICADO " + id + " 1/3"));
        ack("a", id);
        assertEquals(Catalog.Estado.SELADO, catalogo.entrada(id).estado);
        assertEquals(new Catalog.Totais(1, 1, 0, 1), catalogo.totais());
    }

    @Test
    void ackAtrasadoDeQuemRecebeuOStoreContaComoCopia() throws Exception {
        replicas("a", "b", "c", "d");
        String id = chunk(4112);
        replicador.replicar(id, 1, 9, 4112);
        List<String> primeira = destinos(id);
        ack(primeira.get(0), id);
        ack(primeira.get(1), id);
        esperar(() -> destinos(id).size() == 4); // a ronda 2 já publicou o STORE
        assertTrue(eventos.contains("RONDA " + id + " 2"));
        String quarta = destinos(id).get(3);

        ack(primeira.get(2), id); // atrasado, mas recebeu o STORE na 1.ª ronda
        assertEquals(3, catalogo.copias(id).size());
        assertTrue(eventos.contains("REPLICADO " + id + " 3/3"));
        assertEquals(0, registry.reservados(quarta), "a reserva pendente da 2.ª ronda foi libertada");
    }

    // ---------------------------------------------------------------------------------------------

    private void replicas(String... ids) {
        for (String id : ids) {
            registry.onHeartbeat(id, 0, 64L << 20);
        }
    }

    /** Grava um .bin aleatório e o seu .hdr em selados/ e devolve o chunkId (SHA-256 do .bin). */
    private String chunk(int bytes) throws IOException, GeneralSecurityException {
        byte[] bin = new byte[bytes];
        RNG.nextBytes(bin);
        String id = ChunkCrypto.sha256Hex(bin);
        Files.write(selados.resolve(id + ".bin"), bin);
        Files.writeString(selados.resolve(id + ".hdr"), "1;c2FsdA==;bm9uY2U=\n", StandardCharsets.US_ASCII);
        return id;
    }

    /** Réplicas a quem foi publicado o STORE do chunk, pela ordem de envio. */
    private List<String> destinos(String chunkId) {
        List<String> ids = new ArrayList<>();
        synchronized (publicados) {
            for (String p : publicados) {
                String[] partes = p.split("\\|", 2);
                if (partes[1].startsWith("STORE;" + chunkId + ";")) {
                    ids.add(partes[0].substring("tpf-r-".length()));
                }
            }
        }
        return ids;
    }

    private void ack(String replica, String chunkId) {
        replicador.onAck(replica, "ACK;" + replica + ";" + chunkId + ";" + chunkId);
    }

    private static String b64(Path ficheiro) throws IOException {
        return Base64.getEncoder().encodeToString(Files.readAllBytes(ficheiro));
    }

    private static void esperar(BooleanSupplier condicao) throws InterruptedException {
        long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condicao.getAsBoolean()) {
            assertTrue(System.nanoTime() < limite, "condição não satisfeita em 5 s");
            Thread.sleep(10);
        }
    }
}
