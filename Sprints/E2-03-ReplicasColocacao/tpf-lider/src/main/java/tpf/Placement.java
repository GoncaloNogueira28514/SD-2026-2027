package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Colocação por rendezvous hashing ponderado (weighted rendezvous / highest random weight): para cada
 * chunk, cada réplica candidata recebe um score pseudoaleatório mas determinístico, ponderado pelo seu
 * espaço livre, e o chunk vai para as réplicas com maior score.
 *
 * <pre>
 * u     = (v + 0.5) / 2^53, com v = primeiros 53 bits de SHA-256(chunkId + "|" + replicaId)   → u ∈ ]0,1[
 * score = livre^ALFA / -ln(u)
 * </pre>
 *
 * <p>Como -ln(u) segue uma distribuição exponencial de média 1, a réplica i fica em primeiro lugar com
 * probabilidade livre_i^ALFA / Σ livre_j^ALFA. Com ALFA = 1, uma réplica com o dobro do espaço livre
 * recebe o dobro dos chunks; com ALFA = 0 todas as candidatas são igualmente prováveis.
 *
 * <p>Não tem estado: o resultado só depende do chunkId e dos espaços livres recebidos, por isso o mesmo
 * chunk com o mesmo estado dá sempre a mesma escolha. Quem mantém e reserva o espaço livre é o
 * ReplicaRegistry, que chama choose dentro da sua secção sincronizada.
 */
public final class Placement {

    private static final double DOIS_53 = 9007199254740992.0; // 2^53

    private Placement() {
    }

    /**
     * Escolhe até count réplicas para o chunk, com ALFA e MARGEM_BYTES de Wire.
     *
     * @param chunkId  identificador do chunk (SHA-256 do .bin)
     * @param tamanho  bytes do .bin a guardar
     * @param count    número máximo de réplicas a escolher
     * @param vivas    réplicas candidatas (não MORTA) e o seu espaço livre efetivo, em bytes
     * @param exclude  réplicas que não podem ser escolhidas (por exemplo, as já tentadas)
     * @return as réplicas escolhidas, por ordem decrescente de score
     */
    public static List<String> choose(String chunkId, long tamanho, int count, Map<String, Long> vivas,
                                      Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA, Wire.MARGEM_BYTES);
    }

    /** Versão com alfa e margem explícitos, usada na experiência da distribuição (α = 0, 1 e 2). */
    public static List<String> choose(String chunkId, long tamanho, int count, Map<String, Long> vivas,
                                      Set<String> exclude, double alfa, long margem) {
        List<Pontuada> candidatas = new ArrayList<>();
        for (Map.Entry<String, Long> replica : vivas.entrySet()) {
            String id = replica.getKey();
            long livre = replica.getValue();
            if (exclude.contains(id) || livre < tamanho + margem) {
                continue;
            }
            candidatas.add(new Pontuada(id, score(chunkId, id, livre, alfa)));
        }
        // score decrescente; em caso de empate (praticamente impossível), o id desempata e mantém o determinismo
        candidatas.sort(Comparator.comparingDouble(Pontuada::score).reversed().thenComparing(Pontuada::id));
        List<String> escolhidas = new ArrayList<>();
        for (int i = 0; i < candidatas.size() && escolhidas.size() < count; i++) {
            escolhidas.add(candidatas.get(i).id());
        }
        return escolhidas;
    }

    /** livre^alfa / -ln(u). */
    static double score(String chunkId, String replicaId, long livre, double alfa) {
        return Math.pow(livre, alfa) / -Math.log(u(chunkId, replicaId));
    }

    /**
     * u = (v + 0.5) / 2^53, com v igual aos primeiros 53 bits de SHA-256(chunkId + "|" + replicaId). O
     * +0.5 afasta u de 0 (onde -ln u seria infinito); o arredondamento de vírgula flutuante pode levar o
     * maior v a dar exatamente 1.0 (onde -ln u seria 0), por isso esse caso é puxado para o double
     * imediatamente abaixo de 1.
     */
    static double u(String chunkId, String replicaId) {
        byte[] hash = sha256((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
        long v = ByteBuffer.wrap(hash, 0, 8).getLong() >>> 11; // 64 - 11 = 53 bits mais significativos
        double u = (v + 0.5) / DOIS_53;
        return u < 1.0 ? u : Math.nextDown(1.0);
    }

    private static byte[] sha256(byte[] dados) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(dados);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("o JDK não tem SHA-256", e); // obrigatório em todas as JVM
        }
    }

    private record Pontuada(String id, double score) {
    }
}
