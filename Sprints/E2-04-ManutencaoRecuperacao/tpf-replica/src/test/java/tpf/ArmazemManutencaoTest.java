package tpf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** E2-04 na réplica: FETCH, DELETE, POSSE?, manifesto só com versão superior e cópias corrompidas. */
class ArmazemManutencaoTest {

    private static final SecureRandom RNG = new SecureRandom();
    private static final byte[] HDR = "1;c2FsdA==;bm9uY2U=\n".getBytes(StandardCharsets.US_ASCII);

    @TempDir
    Path pasta;

    private static byte[] aleatorio(int n) {
        byte[] b = new byte[n];
        RNG.nextBytes(b);
        return b;
    }

    private static Wire.Manifesto manifesto(long versao) {
        byte[] dados = aleatorio(4112);
        return new Wire.Manifesto(versao, ArmazemChunks.sha256Hex(dados), 1, aleatorio(32), aleatorio(12), dados);
    }

    @Test
    void lerApagarETrecho() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        byte[] bin = aleatorio(5000);
        String id = ArmazemChunks.sha256Hex(bin);
        armazem.guardar(id, HDR, bin);

        ArmazemChunks.Lido lido = armazem.ler(id);
        assertEquals("1;c2FsdA==;bm9uY2U=", lido.hdr());
        assertArrayEquals(bin, lido.bin());
        assertArrayEquals(Arrays.copyOfRange(bin, 1000, 2024), armazem.trecho(id, 1000, 1024));
        assertNull(armazem.trecho(id, 4500, 1024), "intervalo fora do ficheiro");
        assertNull(armazem.ler("0".repeat(64)));

        assertEquals(5000, armazem.apagar(id));
        assertEquals(0, armazem.usados());
        assertFalse(Files.exists(pasta.resolve(id + ".bin")));
        assertFalse(Files.exists(pasta.resolve(id + ".hdr")));
        assertEquals(-1, armazem.apagar(id));
        assertNull(armazem.trecho(id, 0, 10));
    }

    @Test
    void respostaDePosseIgualAoQueOLiderCalcula() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        byte[] bin = aleatorio(5000);
        String id = ArmazemChunks.sha256Hex(bin);
        armazem.guardar(id, HDR, bin);
        byte[] nonce = aleatorio(16);
        byte[] junto = new byte[16 + 1024];
        System.arraycopy(nonce, 0, junto, 0, 16);
        System.arraycopy(bin, 300, junto, 16, 1024);
        assertEquals(ArmazemChunks.sha256Hex(junto), ArmazemChunks.respostaPosse(nonce, armazem.trecho(id, 300, 1024)));
    }

    @Test
    void manifestoSoComVersaoSuperiorEPersistido() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        assertEquals(0, armazem.versaoManifesto());
        assertNull(armazem.manifesto());

        Wire.Manifesto v2 = manifesto(2);
        assertEquals(ArmazemChunks.ResultadoManifesto.GUARDADO, armazem.guardarManifesto(v2));
        assertEquals(ArmazemChunks.ResultadoManifesto.ANTIGO, armazem.guardarManifesto(manifesto(1)));
        assertEquals(ArmazemChunks.ResultadoManifesto.ANTIGO, armazem.guardarManifesto(manifesto(2)));
        Wire.Manifesto adulterado = new Wire.Manifesto(3, "f".repeat(64), 1, new byte[32], new byte[12], aleatorio(10));
        assertEquals(ArmazemChunks.ResultadoManifesto.HASH_DIFERE, armazem.guardarManifesto(adulterado));
        assertEquals(2, armazem.versaoManifesto());
        assertEquals(v2.encode(), armazem.manifesto());
        assertFalse(Files.exists(pasta.resolve(".manifesto.tmp")));

        // o manifesto sobrevive ao reinício e não conta como chunk (nem para usados nem para o inventário)
        ArmazemChunks reaberto = new ArmazemChunks(pasta, 1 << 20);
        assertEquals(2, reaberto.versaoManifesto());
        assertEquals(v2.encode(), reaberto.manifesto());
        assertEquals(0, reaberto.usados());
        assertEquals(List.of(), reaberto.inventario());
        assertEquals(ArmazemChunks.ResultadoManifesto.GUARDADO, reaberto.guardarManifesto(manifesto(3)));
    }

    @Test
    void copiaCorrompidaESubstituidaPorUmStore() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        byte[] bin = aleatorio(1000);
        String id = ArmazemChunks.sha256Hex(bin);
        armazem.guardar(id, HDR, bin);
        byte[] corrompido = bin.clone();
        corrompido[10] ^= 1;
        Files.write(pasta.resolve(id + ".bin"), corrompido);

        assertEquals(ArmazemChunks.Resultado.GUARDADO, armazem.guardar(id, HDR, bin), "não responde JA_EXISTIA");
        assertArrayEquals(bin, Files.readAllBytes(pasta.resolve(id + ".bin")));
        assertEquals(1000, armazem.usados());
        assertTrue(armazem.inventario().contains(id));
    }
}
