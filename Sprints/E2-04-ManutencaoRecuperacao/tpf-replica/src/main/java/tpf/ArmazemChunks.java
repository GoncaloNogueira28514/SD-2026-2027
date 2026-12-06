package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * Chunks guardados pela réplica em dados-&lt;id&gt;/: &lt;chunkId&gt;.bin (texto cifrado + tag GCM) e
 * &lt;chunkId&gt;.hdr (keyVersion;salt;nonce). A réplica só guarda texto cifrado: não tem a master key,
 * por isso não consegue decifrar nada, e só confere a integridade pelo SHA-256 (o chunkId).
 *
 * <p>E2-04: também lê (FETCH), apaga (DELETE) e lê intervalos (POSSE?) de chunks, e guarda o manifesto
 * mais recente em manifesto.bin (a mensagem MANIFESTO tal como chegou, cifrada), só se a versão for
 * superior à guardada e sempre de forma atómica.
 *
 * <p>usados é a soma dos &lt;chunkId&gt;.bin (o manifesto não conta), calculada no arranque e mantida a cada
 * STORE e DELETE. Os métodos são synchronized: as mensagens são tratadas na thread de trabalho e o HB lê
 * usados e a versão do manifesto.
 */
final class ArmazemChunks {

    enum Resultado {
        /** Ficheiros gravados: pode enviar ACK. */
        GUARDADO,
        /** O chunk já existia, com o hash certo: ACK sem reescrever. */
        JA_EXISTIA,
        /** usados + tamanho > quota: recusado, sem ACK. */
        QUOTA,
        /** O SHA-256 do .bin difere do chunkId (ou o chunkId não é um SHA-256): recusado, sem ACK. */
        HASH_DIFERE
    }

    enum ResultadoManifesto {
        /** Versão superior à guardada: substituiu manifesto.bin. */
        GUARDADO,
        /** Versão igual ou inferior à guardada: ignorado. */
        ANTIGO,
        /** O SHA-256 dos dados difere do chunkId do manifesto: ignorado. */
        HASH_DIFERE
    }

    /** Um chunk lido do disco: o .hdr (texto keyVersion;salt;nonce) e o .bin. */
    record Lido(String hdr, byte[] bin) {
    }

    static final String MANIFESTO = "manifesto.bin";
    private static final String TEMPORARIO = ".store.tmp"; // não acaba em .bin: não conta para usados
    private static final String TEMPORARIO_MANIFESTO = ".manifesto.tmp";
    private static final String FORMATO_CHUNK = "[0-9a-f]{64}";

    private final Path pasta;
    private final long quota;
    private long usados;
    private long versaoManifesto;
    private String manifesto; // mensagem MANIFESTO guardada, ou null

    ArmazemChunks(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        Files.createDirectories(pasta);
        Files.deleteIfExists(pasta.resolve(TEMPORARIO)); // resto de um STORE interrompido a meio
        Files.deleteIfExists(pasta.resolve(TEMPORARIO_MANIFESTO));
        long soma = 0;
        for (Path bin : bins()) {
            soma += Files.size(bin);
        }
        this.usados = soma;
        lerManifesto();
    }

    /**
     * Lê manifesto.bin (a fonte de verdade é o disco: se o ficheiro for substituído, a réplica passa a
     * servir e a anunciar o que lá está). Um ficheiro ilegível conta como nenhum manifesto.
     */
    private void lerManifesto() throws IOException {
        Path ficheiroManifesto = pasta.resolve(MANIFESTO);
        versaoManifesto = 0;
        manifesto = null;
        if (Files.exists(ficheiroManifesto)) {
            try {
                String texto = Files.readString(ficheiroManifesto, StandardCharsets.US_ASCII).strip();
                versaoManifesto = Wire.Manifesto.decode(texto).versao();
                manifesto = texto;
            } catch (IllegalArgumentException e) {
                System.err.println(ficheiroManifesto + " ilegível, ignorado: " + e.getMessage());
            }
        }
    }

    /**
     * Trata um STORE: confere se já existe, a quota e o hash e só então grava o .hdr e depois o .bin, cada um
     * num temporário forçado para o disco e movido com ATOMIC_MOVE. Quando devolve GUARDADO, os dois
     * ficheiros já estão completos no disco e o ACK pode ser enviado. Um chunk que já existe só é aceite sem
     * ser reescrito se o seu hash estiver certo; uma cópia corrompida é substituída.
     */
    synchronized Resultado guardar(String chunkId, byte[] hdr, byte[] bin) throws IOException {
        if (!chunkId.matches(FORMATO_CHUNK)) { // também impede caminhos como ../../x
            return Resultado.HASH_DIFERE;
        }
        Path ficheiroBin = pasta.resolve(chunkId + ".bin");
        long existente = 0;
        if (Files.exists(ficheiroBin)) {
            if (sha256Hex(Files.readAllBytes(ficheiroBin)).equals(chunkId) && Files.exists(pasta.resolve(chunkId + ".hdr"))) {
                return Resultado.JA_EXISTIA;
            }
            existente = Files.size(ficheiroBin); // cópia corrompida: vai ser substituída
        }
        if (usados - existente + bin.length > quota) {
            return Resultado.QUOTA;
        }
        if (!sha256Hex(bin).equals(chunkId)) {
            return Resultado.HASH_DIFERE;
        }
        gravarAtomico(pasta.resolve(chunkId + ".hdr"), hdr, TEMPORARIO);
        gravarAtomico(ficheiroBin, bin, TEMPORARIO); // o .bin por último: um .bin tem sempre o seu .hdr
        usados += bin.length - existente;
        return Resultado.GUARDADO;
    }

    /** FETCH: o .hdr e o .bin do chunk, tal como estão no disco (sem verificar), ou null se não existir. */
    synchronized Lido ler(String chunkId) throws IOException {
        if (!chunkId.matches(FORMATO_CHUNK)) {
            return null;
        }
        Path bin = pasta.resolve(chunkId + ".bin");
        Path hdr = pasta.resolve(chunkId + ".hdr");
        if (!Files.exists(bin) || !Files.exists(hdr)) {
            return null;
        }
        return new Lido(Files.readString(hdr, StandardCharsets.US_ASCII).strip(), Files.readAllBytes(bin));
    }

    /** DELETE: apaga o .bin e o .hdr e atualiza usados. Devolve os bytes libertados, ou -1 se não existia. */
    synchronized long apagar(String chunkId) throws IOException {
        if (!chunkId.matches(FORMATO_CHUNK)) {
            return -1;
        }
        Path bin = pasta.resolve(chunkId + ".bin");
        long tamanho = Files.exists(bin) ? Files.size(bin) : -1;
        Files.deleteIfExists(bin); // o .bin primeiro: nunca fica um .bin sem o seu .hdr
        Files.deleteIfExists(pasta.resolve(chunkId + ".hdr"));
        if (tamanho >= 0) {
            usados = Math.max(0, usados - tamanho);
        }
        return tamanho;
    }

    /**
     * POSSE?: comprimento bytes do .bin a partir de inicio, ou null se o chunk não existir ou o intervalo
     * sair do ficheiro.
     */
    synchronized byte[] trecho(String chunkId, long inicio, int comprimento) throws IOException {
        if (!chunkId.matches(FORMATO_CHUNK) || inicio < 0 || comprimento < 0) {
            return null;
        }
        Path bin = pasta.resolve(chunkId + ".bin");
        if (!Files.exists(bin)) {
            return null;
        }
        try (FileChannel c = FileChannel.open(bin, StandardOpenOption.READ)) {
            if (inicio + comprimento > c.size()) {
                return null;
            }
            ByteBuffer buffer = ByteBuffer.allocate(comprimento);
            while (buffer.hasRemaining()) {
                if (c.read(buffer, inicio + buffer.position()) < 0) {
                    return null;
                }
            }
            return buffer.array();
        }
    }

    /**
     * MANIFESTO vindo do líder: guarda-o em manifesto.bin só se a versão for superior à guardada, por meio de
     * um temporário e ATOMIC_MOVE. A réplica não consegue decifrá-lo: só confere que o SHA-256 dos dados é o
     * chunkId anunciado.
     */
    synchronized ResultadoManifesto guardarManifesto(Wire.Manifesto m) throws IOException {
        lerManifesto();
        if (m.versao() <= versaoManifesto) {
            return ResultadoManifesto.ANTIGO;
        }
        if (!sha256Hex(m.dados()).equals(m.chunkId())) {
            return ResultadoManifesto.HASH_DIFERE;
        }
        String texto = m.encode();
        gravarAtomico(pasta.resolve(MANIFESTO), (texto + "\n").getBytes(StandardCharsets.US_ASCII), TEMPORARIO_MANIFESTO);
        versaoManifesto = m.versao();
        manifesto = texto;
        return ResultadoManifesto.GUARDADO;
    }

    /** Versão do manifesto guardado (0 se nenhum): vai em cada HB. */
    synchronized long versaoManifesto() {
        return versaoManifesto;
    }

    /** A mensagem MANIFESTO guardada em manifesto.bin, para responder a MANIFESTO?, ou null se não houver. */
    synchronized String manifesto() throws IOException {
        lerManifesto();
        return manifesto;
    }

    synchronized long usados() {
        return usados;
    }

    long quota() {
        return quota;
    }

    Path pasta() {
        return pasta;
    }

    /** chunkIds de todos os &lt;chunkId&gt;.bin da pasta, para a mensagem INVENTARIO. */
    synchronized List<String> inventario() throws IOException {
        List<String> ids = new ArrayList<>();
        for (Path bin : bins()) {
            String nome = bin.getFileName().toString();
            ids.add(nome.substring(0, nome.length() - ".bin".length()));
        }
        ids.sort(null);
        return ids;
    }

    /** Os &lt;chunkId&gt;.bin da pasta: o manifesto.bin e os temporários ficam de fora. */
    private List<Path> bins() throws IOException {
        List<Path> lista = new ArrayList<>();
        try (DirectoryStream<Path> bins = Files.newDirectoryStream(pasta, "*.bin")) {
            for (Path bin : bins) {
                if (bin.getFileName().toString().matches(FORMATO_CHUNK + "\\.bin")) {
                    lista.add(bin);
                }
            }
        }
        return lista;
    }

    private void gravarAtomico(Path destino, byte[] dados, String nomeTemporario) throws IOException {
        Path temporario = pasta.resolve(nomeTemporario);
        try (FileChannel c = FileChannel.open(temporario,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(dados);
            while (buffer.hasRemaining()) {
                c.write(buffer);
            }
            c.force(true);
        }
        Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("o JDK não tem SHA-256", e);
        }
    }

    /** Resposta a um desafio de posse: SHA-256(nonce || trecho), em hexadecimal. */
    static String respostaPosse(byte[] nonce, byte[] trecho) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(nonce);
            sha.update(trecho);
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("o JDK não tem SHA-256", e);
        }
    }
}
