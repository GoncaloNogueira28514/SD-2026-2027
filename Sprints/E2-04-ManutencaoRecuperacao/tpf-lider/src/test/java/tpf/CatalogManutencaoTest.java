package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** E2-04: manifesto, cópias que contam (não MORTA), excesso, intervalos de LSN e R dinâmico. */
class CatalogManutencaoTest {

    private static final String A = "a".repeat(64);
    private static final String B = "b".repeat(64);
    private static final String C = "c".repeat(64);

    @TempDir
    Path pasta;

    private final AtomicInteger r = new AtomicInteger(3);
    private final AtomicLong relogio = new AtomicLong(1_000_000);
    private final ReplicaRegistry registry = new ReplicaRegistry((t, d) -> { }, relogio::get, 6000, 10000);

    private Catalog carregar() throws IOException {
        return Catalog.carregar(pasta.resolve("catalogo.txt"), pasta.resolve(".catalogo.tmp"), r::get, (t, d) -> { });
    }

    @Test
    void manifestoIdaEVolta() throws IOException {
        Catalog catalogo = carregar();
        catalogo.adicionar(A, 1, 40, 4112);
        catalogo.adicionar(B, 41, 75, 8208);
        catalogo.confirmar(A, "r1");
        catalogo.confirmar(A, "r2");
        catalogo.confirmar(B, "r3");

        byte[] texto = catalogo.paraManifesto(5);
        assertEquals(0, texto.length % Wire.PAD_BYTES, "o manifesto leva padding até PAD_BYTES");
        Catalog lido = Catalog.deManifesto(texto);
        assertEquals(5, lido.versaoManifesto());
        assertEquals(3, lido.r());
        assertEquals(2, lido.entradas().size());
        assertEquals(Set.of("r1", "r2"), lido.copias(A));
        assertEquals(Catalog.Estado.DURAVEL, lido.entrada(A).estado);
        assertEquals(41, lido.entrada(B).lsnDe);
    }

    @Test
    void umChunkDeRegistosNaoPassaPorManifesto() {
        byte[] chunk = new Chunk(List.of(new Registo(1, 1, "a", "b", "texto"))).serializar(Wire.PAD_BYTES);
        assertThrows(IllegalArgumentException.class, () -> Catalog.deManifesto(chunk));
        assertThrows(IllegalArgumentException.class, () -> Catalog.deManifesto(new byte[Wire.PAD_BYTES]));
    }

    @Test
    void soContamAsCopiasEmReplicasNaoMortas() throws IOException {
        Catalog catalogo = carregar();
        catalogo.adicionar(A, 1, 10, 4112);
        for (String id : List.of("r1", "r2", "r3")) {
            registry.onHeartbeat(id, 0, 1 << 20);
            catalogo.confirmar(A, id);
        }
        relogio.addAndGet(7000); // r1, r2 e r3 ficam SUSPEITA: continuam a contar
        registry.onHeartbeat("r2", 0, 1 << 20);
        registry.onHeartbeat("r3", 0, 1 << 20);
        registry.atualizarEstados();
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, registry.estado("r1"));
        assertEquals(3, catalogo.copiasNaoMortas(A, registry).size());
        relogio.addAndGet(4000); // r1 MORTA: deixa de contar, mas continua no catálogo
        registry.onHeartbeat("r2", 0, 1 << 20);
        registry.onHeartbeat("r3", 0, 1 << 20);
        registry.atualizarEstados();
        assertEquals(Set.of("r2", "r3"), catalogo.copiasNaoMortas(A, registry));
        assertEquals(new Catalog.Contagens(1, 0, 0), catalogo.contagens(registry));
        assertEquals(3, catalogo.copias(A).size());
    }

    @Test
    void excessoSaiDasReplicasComMenosEspacoLivre() throws IOException {
        Catalog catalogo = carregar();
        catalogo.adicionar(A, 1, 10, 4112);
        long mb = 1 << 20;
        registry.onHeartbeat("grande", 0, 8 * mb);
        registry.onHeartbeat("pequena", 0, 2 * mb);
        registry.onHeartbeat("media", 0, 4 * mb);
        registry.onHeartbeat("outra", 0, 6 * mb);
        for (String id : List.of("grande", "pequena", "media", "outra")) {
            catalogo.confirmar(A, id);
        }
        assertEquals(List.of("pequena"), catalogo.escolherExcesso(A, registry));
        assertEquals(Set.of("grande", "media", "outra"), catalogo.copias(A));
        r.set(2); // /config r 2
        assertEquals(List.of("media"), catalogo.escolherExcesso(A, registry));
        assertEquals(List.of(), catalogo.escolherExcesso(A, registry));
    }

    @Test
    void chunksEntreERemocoes() throws IOException {
        Catalog catalogo = carregar();
        catalogo.adicionar(B, 41, 75, 4112);
        catalogo.adicionar(A, 1, 40, 4112);
        catalogo.adicionar(C, 76, 90, 4112);
        assertEquals(List.of(A, B), catalogo.chunksEntre(30, 50).stream().map(e -> e.chunkId).toList());
        assertEquals(List.of(C), catalogo.chunksEntre(90, 200).stream().map(e -> e.chunkId).toList());
        assertTrue(catalogo.chunksEntre(91, 200).isEmpty());
        assertEquals(90, catalogo.ultimoLsn());

        catalogo.confirmar(A, "r1");
        catalogo.confirmar(B, "r1");
        long geracao = catalogo.geracao();
        assertTrue(catalogo.removerReplica(A, "r1"));
        assertFalse(catalogo.removerReplica(A, "r1"));
        assertTrue(catalogo.geracao() > geracao, "uma alteração muda a geração (o manifesto é republicado)");
        assertEquals(1, catalogo.removerReplicaDeTodos("r1"));
    }

    @Test
    void restaurarSoGravaNoFimDaRecuperacao() throws IOException {
        Catalog origem = carregar();
        origem.adicionar(A, 1, 10, 4112);
        origem.confirmar(A, "r1");
        Catalog doManifesto = Catalog.deManifesto(origem.paraManifesto(2));
        Files.delete(pasta.resolve("catalogo.txt")); // o disco do líder perdeu-se

        Catalog novo = carregar();
        novo.restaurar(doManifesto);
        novo.adicionarReplica(A, "r2"); // INVENTARIO durante a recuperação
        assertFalse(Files.exists(pasta.resolve("catalogo.txt")), "ainda não é gravado");
        novo.ativarPersistencia();
        assertTrue(Files.readString(pasta.resolve("catalogo.txt")).contains("r1,r2"));
    }
}
