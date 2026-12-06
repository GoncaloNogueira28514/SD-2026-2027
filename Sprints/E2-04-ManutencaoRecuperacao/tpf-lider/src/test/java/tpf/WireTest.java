package tpf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/** E2-04: encode/decode de todas as mensagens, validação dos campos e Wire igual nos dois projetos. */
class WireTest {

    private static final String C1 = "a".repeat(64);
    private static final String C2 = "b".repeat(64);
    private static final byte[] SALT = new byte[32];
    private static final byte[] NONCE = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
    private static final byte[] DADOS = {9, 8, 7, 6, 5};

    @Test
    void idaEVoltaDeTodasAsMensagens() {
        Wire.Store store = Wire.Store.decode(new Wire.Store(C1, "1;s;n\n".getBytes(), DADOS).encode());
        assertEquals(C1, store.chunkId());
        assertArrayEquals(DADOS, store.bin());

        assertEquals(new Wire.Ack("r1", C1, C1), Wire.Ack.decode("ACK;r1;" + C1 + ";" + C1));
        assertEquals(new Wire.Hb("r1", 10, 20, 3), Wire.Hb.decode(new Wire.Hb("r1", 10, 20, 3).encode()));
        assertEquals(new Wire.Fetch("f1", C1), Wire.Fetch.decode("FETCH;f1;" + C1));

        Wire.Data data = Wire.Data.decode(new Wire.Data("r2", "f1", C1, 1, SALT, NONCE, DADOS).encode());
        assertEquals("r2", data.replica());
        assertEquals("f1", data.pedido());
        assertEquals(1, data.versaoChave());
        assertArrayEquals(NONCE, data.nonce());
        assertArrayEquals(DADOS, data.dados());

        assertEquals(new Wire.Delete(C2), Wire.Delete.decode("DELETE;" + C2));

        Wire.Manifesto m = Wire.Manifesto.decode(new Wire.Manifesto(7, C1, 1, SALT, NONCE, DADOS).encode());
        assertEquals(7, m.versao());
        assertArrayEquals(DADOS, m.dados());

        assertEquals("MANIFESTO?;m1", new Wire.PedidoManifesto("m1").encode());
        assertEquals("INVENTARIO?;i3", new Wire.PedidoInventario("i3").encode());
        assertEquals(new Wire.PedidoInventario("i3"), Wire.PedidoInventario.decode("INVENTARIO?;i3"));

        Wire.Inventario inv = new Wire.Inventario("r1", "0", List.of(C1, C2));
        assertEquals("INVENTARIO;r1;0;2;" + C1 + "," + C2, inv.encode());
        assertEquals(inv, Wire.Inventario.decode(inv.encode()));
        assertEquals(List.of(), Wire.Inventario.decode("INVENTARIO;r1;i1;0;").chunkIds());

        Wire.PedidoPosse posse = Wire.PedidoPosse.decode(new Wire.PedidoPosse("p1", C1, 100, 1024, NONCE).encode());
        assertEquals(100, posse.inicio());
        assertEquals(1024, posse.comprimento());
        assertArrayEquals(NONCE, posse.nonce());
        assertEquals(new Wire.Posse("r1", "p1", C2), Wire.Posse.decode("POSSE;r1;p1;" + C2));
    }

    @Test
    void mensagensMalFormadasSaoRecusadas() {
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;f1"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;f1;../../x"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Delete.decode("DELETE;" + C1 + ";a"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Hb.decode("HB;r1;1;2")); // formato do E2-03
        assertThrows(IllegalArgumentException.class, () -> Wire.Hb.decode("HB;r1;-1;2;0"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Inventario.decode("INVENTARIO;r1;0;3;" + C1));
        assertThrows(IllegalArgumentException.class, () -> Wire.Manifesto.decode("MANIFESTO;1;" + C1 + ";1;%%;AA==;AA=="));
        assertThrows(IllegalArgumentException.class, () -> Wire.Posse.decode("ACK;r1;p1;x"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Data.decode("DATA;r;1;2;3"));
    }

    @Test
    void rDinamicoSoAceitaValoresQueChegamADuravel() {
        assertFalse(Wire.rValido(1)); // com W_MIN = 2, um chunk com 1 cópia nunca ficaria DURAVEL
        assertTrue(Wire.rValido(2));
        assertTrue(Wire.rValido(4));
        assertEquals(3, Wire.acksDuravel(5));
        assertEquals("MANIFESTO?", Wire.tipo("MANIFESTO?;m1"));
    }

    @Test
    void wireEIgualNosDoisProjetos() throws IOException {
        Path lider = Path.of("src/main/java/tpf/Wire.java");
        Path replica = Path.of("../tpf-replica/src/main/java/tpf/Wire.java");
        Assumptions.assumeTrue(Files.exists(lider) && Files.exists(replica), "corre a partir de tpf-lider");
        assertEquals(Files.readString(lider), Files.readString(replica),
                "Wire.java é partilhado: tem de ser igual em tpf-lider e tpf-replica");
    }
}
