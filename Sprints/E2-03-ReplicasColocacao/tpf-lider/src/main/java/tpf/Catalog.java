package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;

/**
 * Catálogo do líder: onde estão as cópias de cada chunk selado. Só existe no líder (as réplicas nunca o
 * recebem) e é reescrito de forma atómica em catalogo.txt a cada alteração, com uma linha por chunk:
 *
 * <pre>
 * chunkId;lsnDe;lsnAte;tamanho;replicas;estado
 *   tamanho   bytes do .bin (o que cada réplica guarda e o que se reserva no ReplicaRegistry)
 *   replicas  réplicas com cópia confirmada por ACK válido, separadas por vírgulas (vazio se nenhuma)
 *   estado    SELADO (ainda não cumpre a durabilidade) ou DURAVEL (ACK válidos ≥ max(W_MIN, ⌊R/2⌋+1))
 * </pre>
 *
 * <p>Subreplicado não é um estado: é ter menos de R cópias, e um chunk pode ser DURAVEL e subreplicado
 * ao mesmo tempo (por exemplo, 2 de 3 cópias).
 *
 * <p>Concorrência: é alterado pelo Replicador (selagem, ACK e temporizador das rondas) e lido pelo JDA
 * (/estado) e pelas threads do WebSocket (INVENTARIO). Todos os métodos são synchronized no catálogo,
 * e o ficheiro temporário (.catalogo.tmp) é só dele, para nunca se cruzar com as gravações atómicas de
 * selados/ (.selagem.tmp) nem de replicas.txt (.replicas.tmp), que estão protegidas por outros monitores.
 */
final class Catalog {

    enum Estado { SELADO, DURAVEL }

    /** Resultado de confirmar uma cópia. */
    enum Confirmacao { NOVA_COPIA, FICOU_DURAVEL, DUPLICADA, CHUNK_DESCONHECIDO }

    /** Uma linha do catálogo. Só é alterada com o monitor do catálogo adquirido; para fora saem cópias. */
    static final class EntradaCatalogo {
        final String chunkId;
        final long lsnDe;
        final long lsnAte;
        final long tamanho;
        final Set<String> replicas;
        Estado estado;

        EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, Set<String> replicas, Estado estado) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
            this.replicas = new LinkedHashSet<>(replicas);
            this.estado = estado;
        }

        EntradaCatalogo copia() {
            return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, replicas, estado);
        }

        String paraLinha() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + String.join(",", replicas) + ";" + estado;
        }

        static EntradaCatalogo deLinha(String linha) {
            String[] campos = linha.split(";", -1);
            if (campos.length != 6) {
                throw new IllegalArgumentException("esperados 6 campos separados por ';', encontrados " + campos.length);
            }
            if (!campos[0].matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("chunkId inválido: " + campos[0]);
            }
            Set<String> replicas = new LinkedHashSet<>();
            if (!campos[4].isEmpty()) {
                Collections.addAll(replicas, campos[4].split(","));
            }
            try {
                return new EntradaCatalogo(campos[0], Long.parseLong(campos[1]), Long.parseLong(campos[2]),
                        Long.parseLong(campos[3]), replicas, Estado.valueOf(campos[5]));
            } catch (IllegalArgumentException e) { // NumberFormatException ou estado desconhecido
                throw new IllegalArgumentException("campo inválido (" + e.getMessage() + ")", e);
            }
        }
    }

    /** Totais para /estado. */
    record Totais(int chunks, int selados, int duraveis, int subreplicados) {
    }

    private final Path ficheiro;
    private final Path temporario;
    private final int r;
    private final int acksDuravel;
    private final BiConsumer<String, String> evento;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>(); // pela ordem de selagem

    private Catalog(Path ficheiro, Path temporario, int r, BiConsumer<String, String> evento) {
        this.ficheiro = ficheiro;
        this.temporario = temporario;
        this.r = r;
        this.acksDuravel = Wire.acksDuravel(r);
        this.evento = evento;
    }

    /**
     * Carrega catalogo.txt no arranque do líder (vazio se não existir). Uma linha mal formada ou um chunkId
     * repetido lança IllegalStateException, o que recusa o arranque, como em registos.log.
     *
     * @param evento destino do evento ERRO quando uma gravação falha (por exemplo, disco cheio)
     */
    static Catalog carregar(Path ficheiro, Path temporario, int r, BiConsumer<String, String> evento) throws IOException {
        Catalog catalogo = new Catalog(ficheiro, temporario, r, evento);
        Files.deleteIfExists(temporario); // resto de uma gravação interrompida a meio
        if (!Files.exists(ficheiro)) {
            return catalogo;
        }
        List<String> linhas = Files.readAllLines(ficheiro, StandardCharsets.UTF_8);
        for (int i = 0; i < linhas.size(); i++) {
            String linha = linhas.get(i).strip();
            if (linha.isEmpty()) {
                continue;
            }
            EntradaCatalogo entrada;
            try {
                entrada = EntradaCatalogo.deLinha(linha);
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException(ficheiro + ", linha " + (i + 1) + ": " + e.getMessage());
            }
            if (catalogo.entradas.putIfAbsent(entrada.chunkId, entrada) != null) {
                throw new IllegalStateException(ficheiro + ", linha " + (i + 1) + ": chunkId repetido " + entrada.chunkId);
            }
        }
        return catalogo;
    }

    /** Chunk acabado de selar e gravar em selados/: entra SELADO, sem cópias, e o catálogo é gravado. */
    synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        if (entradas.putIfAbsent(chunkId, new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, Set.of(), Estado.SELADO)) == null) {
            gravar();
        }
    }

    /**
     * ACK válido da réplica para o chunk: junta-a às cópias e passa o chunk a DURAVEL quando os ACK válidos
     * chegam a max(W_MIN, ⌊R/2⌋+1). Grava o catálogo se alguma coisa mudou.
     */
    synchronized Confirmacao confirmar(String chunkId, String replica) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) {
            return Confirmacao.CHUNK_DESCONHECIDO;
        }
        if (!entrada.replicas.add(replica)) {
            return Confirmacao.DUPLICADA;
        }
        boolean ficouDuravel = false;
        if (entrada.estado == Estado.SELADO && entrada.replicas.size() >= acksDuravel) {
            entrada.estado = Estado.DURAVEL;
            ficouDuravel = true;
        }
        gravar();
        return ficouDuravel ? Confirmacao.FICOU_DURAVEL : Confirmacao.NOVA_COPIA;
    }

    /** Réplicas com cópia confirmada do chunk (vazio se o chunk não estiver no catálogo). */
    synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? Set.of() : new LinkedHashSet<>(entrada.replicas);
    }

    synchronized EntradaCatalogo entrada(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? null : entrada.copia();
    }

    synchronized boolean contem(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    /** Cópias de todas as entradas, pela ordem de selagem. */
    synchronized List<EntradaCatalogo> entradas() {
        List<EntradaCatalogo> lista = new ArrayList<>();
        entradas.values().forEach(e -> lista.add(e.copia()));
        return lista;
    }

    /** Número de chunks do catálogo com cópia em cada réplica. */
    synchronized Map<String, Integer> chunksPorReplica() {
        Map<String, Integer> contagem = new TreeMap<>();
        for (EntradaCatalogo e : entradas.values()) {
            for (String replica : e.replicas) {
                contagem.merge(replica, 1, Integer::sum);
            }
        }
        return contagem;
    }

    /** chunkIds que o catálogo diz estarem na réplica. */
    synchronized Set<String> chunksDe(String replica) {
        Set<String> ids = new LinkedHashSet<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.contains(replica)) {
                ids.add(e.chunkId);
            }
        }
        return ids;
    }

    synchronized Totais totais() {
        int selados = 0;
        int duraveis = 0;
        int subreplicados = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.estado == Estado.DURAVEL) {
                duraveis++;
            } else {
                selados++;
            }
            if (e.replicas.size() < r) {
                subreplicados++;
            }
        }
        return new Totais(entradas.size(), selados, duraveis, subreplicados);
    }

    /**
     * gravarAtomico com a falha registada como ERRO: o catálogo em memória fica certo e a gravação seguinte
     * volta a escrevê-lo inteiro, por isso uma falha pontual não perde nada que já esteja em memória.
     */
    private void gravar() {
        try {
            gravarAtomico();
        } catch (IOException e) {
            evento.accept("ERRO", "catalogo;causa=" + Registo.limpar(e.toString()));
        }
    }

    /** Escreve o catálogo inteiro num temporário, força-o para o disco e move-o com ATOMIC_MOVE. */
    synchronized void gravarAtomico() throws IOException {
        StringBuilder texto = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) {
            texto.append(e.paraLinha()).append('\n');
        }
        try (FileChannel c = FileChannel.open(temporario,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buffer = ByteBuffer.wrap(texto.toString().getBytes(StandardCharsets.UTF_8));
            while (buffer.hasRemaining()) {
                c.write(buffer);
            }
            c.force(true);
        }
        Files.move(temporario, ficheiro, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}
