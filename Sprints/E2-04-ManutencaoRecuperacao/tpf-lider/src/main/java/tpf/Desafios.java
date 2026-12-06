package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Desafios de posse pré-calculados pelo líder (desafios.txt), uma linha por desafio:
 *
 * <pre>
 * chunkId;inicio;comprimento;nonce;esperado
 *   inicio, comprimento  intervalo aleatório do .bin, com DESAFIO_BYTES bytes
 *   nonce                16 bytes aleatórios, em Base64
 *   esperado             SHA-256(nonce || bin[inicio, inicio+comprimento[), em hexadecimal
 * </pre>
 *
 * <p>São calculados no momento da selagem, enquanto o líder ainda tem os bytes, DESAFIOS_POR_CHUNK por
 * chunk. Um desafio só é usado uma vez: é retirado do ficheiro (reescrito de forma atómica) antes de ser
 * enviado. Se fosse reutilizado, uma réplica que apagou o chunk podia guardar só as respostas já dadas;
 * como o nonce é novo e o intervalo é desconhecido até ao pedido, a única forma de responder é ter os bytes.
 *
 * <p>Concorrência: gerar é chamado pela selagem (monitor do LeaderBot) e pela recuperação total; usar pelo
 * reconciliador. Todos os métodos são synchronized na própria classe, que não chama nenhuma outra.
 */
final class Desafios {

    /** Um desafio de posse. */
    record Desafio(String chunkId, long inicio, int comprimento, byte[] nonce, String esperado) {
        String paraLinha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + Base64.getEncoder().encodeToString(nonce) + ";"
                    + esperado;
        }

        static Desafio deLinha(String linha) {
            String[] c = linha.split(";", -1);
            if (c.length != 5 || !c[0].matches("[0-9a-f]{64}") || !c[4].matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("esperado chunkId;inicio;comprimento;nonce;esperado");
            }
            return new Desafio(c[0], Long.parseLong(c[1]), Integer.parseInt(c[2]), Base64.getDecoder().decode(c[3]), c[4]);
        }
    }

    private static final int NONCE_BYTES = 16;

    private final Path ficheiro;
    private final Path temporario;
    private final SecureRandom rng = new SecureRandom();
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    private Desafios(Path ficheiro, Path temporario) {
        this.ficheiro = ficheiro;
        this.temporario = temporario;
    }

    /** Lê desafios.txt (vazio se não existir). Uma linha mal formada é ignorada: só se perde esse desafio. */
    static Desafios carregar(Path ficheiro, Path temporario) throws IOException {
        Desafios desafios = new Desafios(ficheiro, temporario);
        Files.deleteIfExists(temporario);
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) {
                    continue;
                }
                try {
                    Desafio d = Desafio.deLinha(linha.strip());
                    desafios.porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).add(d);
                } catch (IllegalArgumentException e) {
                    System.err.println(ficheiro + ": linha ignorada (" + e.getMessage() + ")");
                }
            }
        }
        return desafios;
    }

    /** Resposta certa a um desafio: SHA-256(nonce || trecho), em hexadecimal (igual ao que a réplica calcula). */
    static String resposta(byte[] nonce, byte[] trecho) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(nonce);
            sha.update(trecho);
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("o JDK não tem SHA-256", e);
        }
    }

    /**
     * Pré-calcula n desafios para o chunk, cada um sobre um intervalo aleatório de bytesPorDesafio bytes do
     * texto cifrado, e acrescenta-os a desafios.txt (com force antes de voltar).
     */
    synchronized void gerar(String chunkId, byte[] cifrado, int n, int bytesPorDesafio) throws IOException {
        int comprimento = Math.min(bytesPorDesafio, cifrado.length);
        if (comprimento <= 0) {
            return;
        }
        List<Desafio> novos = new ArrayList<>();
        StringBuilder linhas = new StringBuilder();
        for (int i = 0; i < n; i++) {
            int inicio = cifrado.length == comprimento ? 0 : rng.nextInt(cifrado.length - comprimento + 1);
            byte[] nonce = new byte[NONCE_BYTES];
            rng.nextBytes(nonce);
            byte[] trecho = new byte[comprimento];
            System.arraycopy(cifrado, inicio, trecho, 0, comprimento);
            Desafio d = new Desafio(chunkId, inicio, comprimento, nonce, resposta(nonce, trecho));
            novos.add(d);
            linhas.append(d.paraLinha()).append('\n');
        }
        try (FileChannel c = FileChannel.open(ficheiro,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            escrever(c, linhas.toString());
            c.force(true);
        }
        porChunk.computeIfAbsent(chunkId, k -> new ArrayDeque<>()).addAll(novos);
    }

    /** Gera os desafios de um chunk só se ainda não tiver nenhum (recuperação total). */
    synchronized void gerarSeFaltar(String chunkId, byte[] cifrado) throws IOException {
        if (!porChunk.containsKey(chunkId)) {
            gerar(chunkId, cifrado, Wire.DESAFIOS_POR_CHUNK, Wire.DESAFIO_BYTES);
        }
    }

    /**
     * Retira um desafio ainda não usado do chunk e reescreve desafios.txt sem ele, antes de o devolver: um
     * desafio nunca é enviado duas vezes, mesmo que o líder reinicie. Devolve null se o chunk já não tiver.
     */
    synchronized Desafio usar(String chunkId) throws IOException {
        Deque<Desafio> fila = porChunk.get(chunkId);
        if (fila == null || fila.isEmpty()) {
            return null;
        }
        Desafio d = fila.poll();
        if (fila.isEmpty()) {
            porChunk.remove(chunkId);
        }
        gravarAtomico();
        return d;
    }

    /** chunkIds que ainda têm desafios por usar. */
    synchronized List<String> chunksComDesafios() {
        return new ArrayList<>(porChunk.keySet());
    }

    /** Número total de desafios por usar. */
    synchronized int restantes() {
        int n = 0;
        for (Deque<Desafio> fila : porChunk.values()) {
            n += fila.size();
        }
        return n;
    }

    private void gravarAtomico() throws IOException {
        StringBuilder texto = new StringBuilder();
        for (Deque<Desafio> fila : porChunk.values()) {
            for (Desafio d : fila) {
                texto.append(d.paraLinha()).append('\n');
            }
        }
        try (FileChannel c = FileChannel.open(temporario,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            escrever(c, texto.toString());
            c.force(true);
        }
        Files.move(temporario, ficheiro, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static void escrever(FileChannel c, String texto) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(texto.getBytes(StandardCharsets.UTF_8));
        while (buffer.hasRemaining()) {
            c.write(buffer);
        }
    }
}
