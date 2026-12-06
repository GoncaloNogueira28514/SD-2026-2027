package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Catalog: durabilidade com R = 3 e W_MIN = 2, formato de catalogo.txt e recarga no arranque. */
class CatalogTest {

    private static final String A = "a".repeat(64);
    private static final String B = "b".repeat(64);

    @TempDir
    Path pasta;

    private final List<String> eventos = new ArrayList<>();

    private Catalog carregar() throws IOException {
        return Catalog.carregar(pasta.resolve("catalogo.txt"), pasta.resolve(".catalogo.tmp"), 3,
                (t, d) -> eventos.add(t + " " + d));
    }

    @Test
    void duravelComDoisAcksDeTres() throws IOException {
        Catalog catalogo = carregar();
        catalogo.adicionar(A, 1, 10, 4112);
        assertEquals(Catalog.Estado.SELADO, catalogo.entrada(A).estado);

        assertEquals(Catalog.Confirmacao.NOVA_COPIA, catalogo.confirmar(A, "r1"));
        assertEquals(Catalog.Estado.SELADO, catalogo.entrada(A).estado);
        assertEquals(Catalog.Confirmacao.DUPLICADA, catalogo.confirmar(A, "r1")); // o mesmo ACK duas vezes conta uma
        assertEquals(Catalog.Confirmacao.FICOU_DURAVEL, catalogo.confirmar(A, "r2"));
        assertEquals(Catalog.Estado.DURAVEL, catalogo.entrada(A).estado);
        assertEquals(new Catalog.Totais(1, 0, 1, 1), catalogo.totais()); // DURAVEL e subreplicado (2/3)

        assertEquals(Catalog.Confirmacao.NOVA_COPIA, catalogo.confirmar(A, "r3"));
        assertEquals(Set.of("r1", "r2", "r3"), catalogo.copias(A));
        assertEquals(new Catalog.Totais(1, 0, 1, 0), catalogo.totais());
        assertEquals(Catalog.Confirmacao.CHUNK_DESCONHECIDO, catalogo.confirmar(B, "r1"));
    }

    @Test
    void sobreviveAoReinicioEFicaSemTemporario() throws IOException {
        Catalog catalogo = carregar();
        catalogo.adicionar(A, 1, 10, 4112);
        catalogo.adicionar(B, 11, 20, 8208);
        catalogo.confirmar(A, "r1");
        catalogo.confirmar(A, "r2");
        catalogo.confirmar(B, "r3");

        assertEquals(List.of(A + ";1;10;4112;r1,r2;DURAVEL", B + ";11;20;8208;r3;SELADO"),
                Files.readAllLines(pasta.resolve("catalogo.txt"), StandardCharsets.UTF_8));
        assertFalse(Files.exists(pasta.resolve(".catalogo.tmp")));

        Catalog recarregado = carregar();
        assertEquals(Set.of("r1", "r2"), recarregado.copias(A));
        assertEquals(Catalog.Estado.DURAVEL, recarregado.entrada(A).estado);
        assertEquals(Catalog.Estado.SELADO, recarregado.entrada(B).estado);
        assertEquals(Set.of(A), recarregado.chunksDe("r1"));
        assertEquals(1, (int) recarregado.chunksPorReplica().get("r3"));
    }

    @Test
    void linhaMalFormadaRecusaOArranque() throws IOException {
        Files.writeString(pasta.resolve("catalogo.txt"), A + ";1;10;4112;r1\n");
        assertThrows(IllegalStateException.class, this::carregar);
        Files.writeString(pasta.resolve("catalogo.txt"), A + ";1;10;4112;;SELADO\n" + A + ";1;10;4112;;SELADO\n");
        assertThrows(IllegalStateException.class, this::carregar); // chunkId repetido
    }
}
