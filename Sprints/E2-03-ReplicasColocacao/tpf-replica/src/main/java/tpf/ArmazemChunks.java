package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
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
 * <p>usados é a soma dos .bin, calculada no arranque e mantida a cada STORE. Os métodos são
 * synchronized: o STORE corre na thread de trabalho e o HB lê usados.
 */
final class ArmazemChunks {

    enum Resultado {
        /** Ficheiros gravados: pode enviar ACK. */
        GUARDADO,
        /** O chunk já existia: ACK sem reescrever. */
        JA_EXISTIA,
        /** usados + tamanho > quota: recusado, sem ACK. */
        QUOTA,
        /** O SHA-256 do .bin difere do chunkId (ou o chunkId não é um SHA-256): recusado, sem ACK. */
        HASH_DIFERE
    }

    private static final String TEMPORARIO = ".store.tmp"; // não acaba em .bin: não conta para usados

    private final Path pasta;
    private final long quota;
    private long usados;

    ArmazemChunks(Path pasta, long quota) throws IOException {
        this.pasta = pasta;
        this.quota = quota;
        Files.createDirectories(pasta);
        Files.deleteIfExists(pasta.resolve(TEMPORARIO)); // resto de um STORE interrompido a meio
        long soma = 0;
        for (Path bin : bins()) {
            soma += Files.size(bin);
        }
        this.usados = soma;
    }

    /**
     * Trata um STORE: confere se já existe, a quota e o hash e só então grava o .hdr e depois o .bin, cada um
     * num temporário forçado para o disco e movido com ATOMIC_MOVE. Quando devolve GUARDADO, os dois
     * ficheiros já estão completos no disco e o ACK pode ser enviado.
     */
    synchronized Resultado guardar(String chunkId, byte[] hdr, byte[] bin) throws IOException {
        if (!chunkId.matches("[0-9a-f]{64}")) { // também impede caminhos como ../../x
            return Resultado.HASH_DIFERE;
        }
        if (Files.exists(pasta.resolve(chunkId + ".bin"))) {
            return Resultado.JA_EXISTIA;
        }
        if (usados + bin.length > quota) {
            return Resultado.QUOTA;
        }
        if (!sha256Hex(bin).equals(chunkId)) {
            return Resultado.HASH_DIFERE;
        }
        gravarAtomico(pasta.resolve(chunkId + ".hdr"), hdr);
        gravarAtomico(pasta.resolve(chunkId + ".bin"), bin); // o .bin por último: um .bin tem sempre o seu .hdr
        usados += bin.length;
        return Resultado.GUARDADO;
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

    /** chunkIds de todos os .bin da pasta, para a mensagem INVENTARIO. */
    synchronized List<String> inventario() throws IOException {
        List<String> ids = new ArrayList<>();
        for (Path bin : bins()) {
            String nome = bin.getFileName().toString();
            ids.add(nome.substring(0, nome.length() - ".bin".length()));
        }
        ids.sort(null);
        return ids;
    }

    private List<Path> bins() throws IOException {
        List<Path> lista = new ArrayList<>();
        try (DirectoryStream<Path> bins = Files.newDirectoryStream(pasta, "*.bin")) {
            bins.forEach(lista::add);
        }
        return lista;
    }

    private void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path temporario = pasta.resolve(TEMPORARIO);
        try (FileChannel c = FileChannel.open(temporario,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(dados);
            while (buffer.hasRemaining()) {
                c.write(buffer);
            }
            c.force(true);
        }
        Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE);
    }

    static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("o JDK não tem SHA-256", e);
        }
    }
}
