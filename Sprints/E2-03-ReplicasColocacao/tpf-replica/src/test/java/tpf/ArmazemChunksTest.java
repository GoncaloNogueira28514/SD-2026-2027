package tpf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** STORE na réplica: quota, hash, idempotência, gravação atómica e usados recalculado no arranque. */
class ArmazemChunksTest {

    private static final SecureRandom RNG = new SecureRandom();
    private static final byte[] HDR = "1;c2FsdA==;bm9uY2U=\n".getBytes(StandardCharsets.US_ASCII);

    @TempDir
    Path pasta;

    private static byte[] aleatorio(int n) {
        byte[] b = new byte[n];
        RNG.nextBytes(b);
        return b;
    }

    @Test
    void guardaOHdrEOBinEContaOsUsados() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        byte[] bin = aleatorio(4112);
        String id = ArmazemChunks.sha256Hex(bin);

        assertEquals(ArmazemChunks.Resultado.GUARDADO, armazem.guardar(id, HDR, bin));
        assertArrayEquals(bin, Files.readAllBytes(pasta.resolve(id + ".bin")));
        assertArrayEquals(HDR, Files.readAllBytes(pasta.resolve(id + ".hdr")));
        assertFalse(Files.exists(pasta.resolve(".store.tmp")));
        assertEquals(4112, armazem.usados());
        assertEquals(List.of(id), armazem.inventario());
    }

    @Test
    void chunkQueJaExisteNaoEReescrito() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        byte[] bin = aleatorio(100);
        String id = ArmazemChunks.sha256Hex(bin);
        armazem.guardar(id, HDR, bin);
        assertEquals(ArmazemChunks.Resultado.JA_EXISTIA, armazem.guardar(id, HDR, bin));
        assertEquals(100, armazem.usados(), "não conta duas vezes");
    }

    @Test
    void recusaPorQuota() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 150);
        byte[] a = aleatorio(100);
        byte[] b = aleatorio(100);
        assertEquals(ArmazemChunks.Resultado.GUARDADO, armazem.guardar(ArmazemChunks.sha256Hex(a), HDR, a));
        assertEquals(ArmazemChunks.Resultado.QUOTA, armazem.guardar(ArmazemChunks.sha256Hex(b), HDR, b));
        assertFalse(Files.exists(pasta.resolve(ArmazemChunks.sha256Hex(b) + ".bin")));
    }

    @Test
    void recusaHashDiferenteEIdsQueNaoSaoSha256() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        byte[] bin = aleatorio(100);
        assertEquals(ArmazemChunks.Resultado.HASH_DIFERE, armazem.guardar("0".repeat(64), HDR, bin));
        assertEquals(ArmazemChunks.Resultado.HASH_DIFERE, armazem.guardar("../../fora", HDR, bin));
        assertEquals(0, armazem.usados());
        assertTrue(armazem.inventario().isEmpty());
    }

    @Test
    void usadosERecalculadoNoArranque() throws IOException {
        ArmazemChunks armazem = new ArmazemChunks(pasta, 1 << 20);
        for (int n : new int[] {100, 200, 300}) {
            byte[] bin = aleatorio(n);
            armazem.guardar(ArmazemChunks.sha256Hex(bin), HDR, bin);
        }
        Files.write(pasta.resolve(".store.tmp"), aleatorio(50)); // resto de um STORE interrompido
        ArmazemChunks reaberto = new ArmazemChunks(pasta, 1 << 20);
        assertEquals(600, reaberto.usados());
        assertEquals(3, reaberto.inventario().size());
        assertFalse(Files.exists(pasta.resolve(".store.tmp")));
    }
}
