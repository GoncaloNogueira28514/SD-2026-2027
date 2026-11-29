package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.GeneralSecurityException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Placement: determinismo, filtros (exclusão e margem) e a distribuição da experiência 5. */
class PlacementTest {

    private static final long MB = 1L << 20;
    private static final long TAMANHO = 4096 + 16;

    private static Map<String, Long> quatroReplicas() {
        Map<String, Long> livres = new LinkedHashMap<>();
        livres.put("r8", 8 * MB);
        livres.put("r2", 2 * MB);
        livres.put("r4", 4 * MB);
        livres.put("r6", 6 * MB);
        return livres;
    }

    private static String chunkId(int i) {
        try {
            return ChunkCrypto.sha256Hex(("chunk-" + i).getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void deterministico() {
        for (int i = 0; i < 100; i++) {
            List<String> a = Placement.choose(chunkId(i), TAMANHO, 3, quatroReplicas(), Set.of());
            List<String> b = Placement.choose(chunkId(i), TAMANHO, 3, quatroReplicas(), Set.of());
            assertEquals(a, b);
            assertEquals(3, a.size());
            assertEquals(3, new HashSet<>(a).size(), "réplicas distintas");
        }
    }

    @Test
    void uFicaNoIntervaloAberto() {
        for (int i = 0; i < 10_000; i++) {
            double u = Placement.u(chunkId(i), "r" + (i % 7));
            assertTrue(u > 0 && u < 1, "u = " + u);
        }
    }

    @Test
    void excluiAsTentadasEAsSemEspaco() {
        Map<String, Long> livres = quatroReplicas();
        livres.put("cheia", TAMANHO + Wire.MARGEM_BYTES - 1); // falta 1 byte para a margem
        for (int i = 0; i < 200; i++) {
            List<String> escolha = Placement.choose(chunkId(i), TAMANHO, 5, livres, Set.of("r8"));
            assertFalse(escolha.contains("r8"));
            assertFalse(escolha.contains("cheia"));
            assertEquals(3, escolha.size()); // r2, r4 e r6
        }
        livres.put("justa", TAMANHO + Wire.MARGEM_BYTES); // exatamente o necessário: é candidata
        assertTrue(Placement.choose(chunkId(1), TAMANHO, 10, livres, Set.of()).contains("justa"));
    }

    @Test
    void devolveMenosQueCountQuandoNaoHaCandidatasSuficientes() {
        Map<String, Long> livres = Map.of("a", 8 * MB, "b", 8 * MB);
        assertEquals(2, Placement.choose(chunkId(0), TAMANHO, 3, livres, Set.of()).size());
        assertEquals(0, Placement.choose(chunkId(0), TAMANHO, 3, Map.of(), Set.of()).size());
    }

    /** Experiência 5: primeira escolha proporcional a livre^α. */
    @Test
    void distribuicaoProporcionalAoEspacoLivre() {
        verificarDistribuicao(1.0, Map.of("r8", 0.40, "r2", 0.10, "r4", 0.20, "r6", 0.30));
        verificarDistribuicao(0.0, Map.of("r8", 0.25, "r2", 0.25, "r4", 0.25, "r6", 0.25));
        verificarDistribuicao(2.0, Map.of("r8", 64 / 120.0, "r2", 4 / 120.0, "r4", 16 / 120.0, "r6", 36 / 120.0));
    }

    private static void verificarDistribuicao(double alfa, Map<String, Double> esperado) {
        int n = 10_000;
        Map<String, Integer> primeiras = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            String primeira = Placement.choose(chunkId(i), TAMANHO, 1, quatroReplicas(), Set.of(), alfa,
                    Wire.MARGEM_BYTES).get(0);
            primeiras.merge(primeira, 1, Integer::sum);
        }
        for (Map.Entry<String, Double> e : esperado.entrySet()) {
            double medido = primeiras.getOrDefault(e.getKey(), 0) / (double) n;
            // com n = 10 000 o desvio padrão é ≤ 0,5 pontos percentuais: 2,5 pontos é uma folga de 5 σ
            assertEquals(e.getValue(), medido, 0.025, "α=" + alfa + ", " + e.getKey());
        }
    }
}
