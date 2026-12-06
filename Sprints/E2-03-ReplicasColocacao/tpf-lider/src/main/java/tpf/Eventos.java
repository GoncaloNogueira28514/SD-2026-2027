package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Registo de eventos do líder (eventos-lider.txt): uma linha instante;TIPO;detalhe por evento, também
 * mostrada na consola como "TIPO detalhe".
 *
 * <p>Desde o E2-03 é uma classe à parte, com o seu próprio monitor, e não um método synchronized do
 * LeaderBot: é chamada por todas as threads (JDA, WebSocket, selagem e temporizadores) enquanto seguram
 * os monitores do LeaderBot, do Replicador, do ReplicaRegistry ou do Catalog. Como Eventos nunca chama
 * nenhuma dessas classes, o seu monitor é sempre o último a ser adquirido e não pode criar um ciclo de
 * espera (deadlock).
 */
final class Eventos {

    private final FileChannel ficheiro;

    Eventos(Path caminho) throws IOException {
        this.ficheiro = FileChannel.open(caminho,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    /** Evento com o instante atual. */
    void evento(String tipo, String detalhe) {
        evento(System.currentTimeMillis(), tipo, detalhe);
    }

    /** Acrescenta instante;tipo;detalhe ao ficheiro. Uma falha aqui não desfaz a operação que a originou. */
    synchronized void evento(long instante, String tipo, String detalhe) {
        System.out.println(tipo + " " + detalhe);
        ByteBuffer buffer = ByteBuffer.wrap((instante + ";" + tipo + ";" + detalhe + "\n").getBytes(StandardCharsets.UTF_8));
        try {
            while (buffer.hasRemaining()) {
                ficheiro.write(buffer);
            }
        } catch (IOException e) {
            System.err.println("Falha ao escrever em " + LeaderBot.EVENTOS + ": " + e.getMessage());
        }
    }
}
