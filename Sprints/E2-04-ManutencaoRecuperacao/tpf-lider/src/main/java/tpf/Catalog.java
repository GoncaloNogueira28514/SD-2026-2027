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
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.IntSupplier;

/**
 * Catálogo do líder: onde estão as cópias de cada chunk selado e que registos contém. É reescrito de
 * forma atómica em catalogo.txt a cada alteração, com uma linha por chunk:
 *
 * <pre>
 * chunkId;lsnDe;lsnAte;tamanho;replicas;estado
 *   tamanho   bytes do .bin (o que cada réplica guarda e o que se reserva no ReplicaRegistry)
 *   replicas  réplicas com cópia confirmada (ACK válido ou INVENTARIO), separadas por vírgulas
 *   estado    SELADO (ainda não cumpriu a durabilidade) ou DURAVEL (ACK válidos ≥ max(W_MIN, ⌊R/2⌋+1))
 * </pre>
 *
 * <p>Subreplicado não é um estado: é ter menos de R cópias em réplicas não MORTA, e um chunk pode ser
 * DURAVEL e subreplicado ao mesmo tempo (por exemplo, 2 de 3 cópias).
 *
 * <p>E2-04: o catálogo é replicado como <b>manifesto</b>, uma cópia cifrada e versionada que vai para
 * todas as réplicas vivas. paraManifesto() serializa-o e deManifesto(byte[]) reconstrói-o:
 *
 * <pre>
 * TPFM;1;&lt;versao&gt;;&lt;r&gt;;&lt;n&gt;\n          cabeçalho: magia, formato, versão do manifesto, R, nº de linhas
 * &lt;linha de catalogo.txt&gt;\n             n linhas, pela ordem de selagem
 * 0x00 ...                              padding até um múltiplo de PAD_BYTES
 * </pre>
 *
 * A versão vai também dentro do texto cifrado: assim uma réplica não consegue fazer passar um manifesto
 * antigo como novo mudando só o número da mensagem MANIFESTO (que vai em claro).
 *
 * <p>Concorrência: é alterado pelo Replicador (selagem, ACK, rondas e reparações), pelo reconciliador
 * (INVENTARIO, excesso, POSSE_FALHOU), pela recuperação (INTEGRIDADE, recuperação total) e por
 * /replica-remover, e lido por /estado, pelo reconciliador e pela recuperação. Todos os métodos são
 * synchronized no catálogo: um ACK é aplicado inteiro (cópia e estado) antes de qualquer outra thread o
 * ler, e para fora só saem cópias das entradas. Os métodos que recebem o ReplicaRegistry chamam-no com o
 * monitor do catálogo adquirido (ordem Catalog → ReplicaRegistry); o registo nunca chama o catálogo.
 */
final class Catalog {

    enum Estado { SELADO, DURAVEL }

    /** Resultado de confirmar uma cópia. */
    enum Confirmacao { NOVA_COPIA, FICOU_DURAVEL, DUPLICADA, CHUNK_DESCONHECIDO }

    private static final String MAGIA_MANIFESTO = "TPFM";
    private static final int FORMATO_MANIFESTO = 1;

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

    /** Chunks com menos de R, exatamente R e mais de R cópias em réplicas não MORTA. */
    record Contagens(int menos, int igual, int mais) {
    }

    private final Path ficheiro;    // null: catálogo só em memória (deManifesto)
    private final Path temporario;
    private final IntSupplier r;
    private final BiConsumer<String, String> evento;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>(); // pela ordem de selagem
    private boolean persistir;
    private long geracao;           // incrementada a cada alteração: o reconciliador sabe se o catálogo mudou
    private long versaoManifesto;   // só nos catálogos lidos de um manifesto

    private Catalog(Path ficheiro, Path temporario, IntSupplier r, BiConsumer<String, String> evento) {
        this.ficheiro = ficheiro;
        this.temporario = temporario;
        this.r = r;
        this.evento = evento;
        this.persistir = ficheiro != null;
    }

    /** Como carregar(ficheiro, temporario, IntSupplier, evento), com um R fixo (E2-03 e testes). */
    static Catalog carregar(Path ficheiro, Path temporario, int r, BiConsumer<String, String> evento) throws IOException {
        return carregar(ficheiro, temporario, () -> r, evento);
    }

    /**
     * Carrega catalogo.txt no arranque do líder (vazio se não existir). Uma linha mal formada ou um chunkId
     * repetido lança IllegalStateException, o que recusa o arranque, como em registos.log.
     *
     * @param r      R atual (pode mudar com /config r)
     * @param evento destino do evento ERRO quando uma gravação falha (por exemplo, disco cheio)
     */
    static Catalog carregar(Path ficheiro, Path temporario, IntSupplier r, BiConsumer<String, String> evento)
            throws IOException {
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

    // ---------------------------------------------------------------------------------------------
    // Escrita replicada (E2-03)
    // ---------------------------------------------------------------------------------------------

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
        if (entrada.estado == Estado.SELADO && entrada.replicas.size() >= Wire.acksDuravel(r.getAsInt())) {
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
        int rAtual = r.getAsInt();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.estado == Estado.DURAVEL) {
                duraveis++;
            } else {
                selados++;
            }
            if (e.replicas.size() < rAtual) {
                subreplicados++;
            }
        }
        return new Totais(entradas.size(), selados, duraveis, subreplicados);
    }

    // ---------------------------------------------------------------------------------------------
    // Manutenção da replicação (E2-04)
    // ---------------------------------------------------------------------------------------------

    /**
     * Cópia de um chunk conhecido que apareceu num INVENTARIO: passa a contar como as confirmadas por ACK
     * (a réplica tem um ficheiro com esse nome, que é o hash do conteúdo). Devolve true se era nova.
     */
    synchronized boolean adicionarReplica(String chunkId, String replica) {
        Confirmacao c = confirmar(chunkId, replica);
        return c == Confirmacao.NOVA_COPIA || c == Confirmacao.FICOU_DURAVEL;
    }

    /**
     * Retira a cópia da réplica (DELETE do excesso, POSSE_FALHOU, INTEGRIDADE, em falta no INVENTARIO).
     * O estado DURAVEL mantém-se: diz que o chunk chegou a cumprir a durabilidade. Devolve true se existia.
     */
    synchronized boolean removerReplica(String chunkId, String replica) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null || !entrada.replicas.remove(replica)) {
            return false;
        }
        gravar();
        return true;
    }

    /** /replica-remover: retira a réplica de todas as entradas. Devolve o número de cópias retiradas. */
    synchronized int removerReplicaDeTodos(String replica) {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.remove(replica)) {
                n++;
            }
        }
        if (n > 0) {
            gravar();
        }
        return n;
    }

    /** Entradas que têm registos no intervalo [lsnDe, lsnAte], por ordem de LSN. */
    synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> lista = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) {
                lista.add(e.copia());
            }
        }
        lista.sort(Comparator.comparingLong(e -> e.lsnDe));
        return lista;
    }

    /**
     * Cópias do chunk em réplicas que não estão MORTA (VIVA e SUSPEITA): são estas que contam para R. Uma
     * réplica desconhecida do registo (removida) não conta. Com a falha 4 (-Dtpf.falha=so-vivas) só contam
     * as VIVA, o que provoca reparações sempre que uma réplica fica SUSPEITA por pouco tempo.
     */
    synchronized Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) {
            return Set.of();
        }
        boolean soVivas = Wire.falha("so-vivas");
        Set<String> contam = new LinkedHashSet<>();
        for (String replica : entrada.replicas) {
            HeartbeatMonitor.Estado estado = registry.estado(replica);
            if (estado == HeartbeatMonitor.Estado.VIVA || (estado == HeartbeatMonitor.Estado.SUSPEITA && !soVivas)) {
                contam.add(replica);
            }
        }
        return contam;
    }

    /**
     * Excesso de cópias, decidido e aplicado de forma atómica: se o chunk tiver mais de R cópias em réplicas
     * não MORTA, retira do catálogo as das réplicas com <b>menos</b> espaço livre até restarem R, e devolve-as
     * (quem chama envia-lhes DELETE). Na mesma secção, nenhum ACK ou remoção concorrente muda a contagem.
     */
    synchronized List<String> escolherExcesso(String chunkId, ReplicaRegistry registry) {
        Set<String> contam = copiasNaoMortas(chunkId, registry);
        int excesso = contam.size() - r.getAsInt();
        if (excesso <= 0) {
            return List.of();
        }
        List<String> ordem = new ArrayList<>(contam);
        ordem.sort(Comparator.comparingLong(registry::livre).thenComparing(Comparator.naturalOrder()));
        List<String> vitimas = new ArrayList<>(ordem.subList(0, excesso));
        EntradaCatalogo entrada = entradas.get(chunkId);
        vitimas.forEach(entrada.replicas::remove);
        gravar();
        return vitimas;
    }

    /** Chunks com menos de R, exatamente R e mais de R cópias em réplicas não MORTA (para /estado). */
    synchronized Contagens contagens(ReplicaRegistry registry) {
        int menos = 0;
        int igual = 0;
        int mais = 0;
        int rAtual = r.getAsInt();
        for (EntradaCatalogo e : entradas.values()) {
            int n = copiasNaoMortas(e.chunkId, registry).size();
            if (n < rAtual) {
                menos++;
            } else if (n == rAtual) {
                igual++;
            } else {
                mais++;
            }
        }
        return new Contagens(menos, igual, mais);
    }

    /** Número de alterações desde o arranque: muda sempre que o conteúdo do catálogo muda. */
    synchronized long geracao() {
        return geracao;
    }

    /** Maior LSN coberto pelo catálogo (0 se vazio). */
    synchronized long ultimoLsn() {
        long ultimo = 0;
        for (EntradaCatalogo e : entradas.values()) {
            ultimo = Math.max(ultimo, e.lsnAte);
        }
        return ultimo;
    }

    // ---------------------------------------------------------------------------------------------
    // Manifesto (E2-04)
    // ---------------------------------------------------------------------------------------------

    /** Serializa o catálogo completo para o manifesto com a versão indicada, com padding até PAD_BYTES. */
    synchronized byte[] paraManifesto(long versao) {
        StringBuilder texto = new StringBuilder();
        texto.append(MAGIA_MANIFESTO).append(';').append(FORMATO_MANIFESTO).append(';').append(versao).append(';')
                .append(r.getAsInt()).append(';').append(entradas.size()).append('\n');
        for (EntradaCatalogo e : entradas.values()) {
            texto.append(e.paraLinha()).append('\n');
        }
        byte[] util = texto.toString().getBytes(StandardCharsets.UTF_8);
        int pad = Wire.PAD_BYTES;
        int total = Math.toIntExact(((long) util.length + pad - 1) / pad * pad);
        byte[] comPadding = new byte[total]; // os bytes que sobram ficam a 0x00
        System.arraycopy(util, 0, comPadding, 0, util.length);
        return comPadding;
    }

    /**
     * Reconstrói um catálogo (só em memória, sem ficheiro) a partir do texto decifrado de um manifesto.
     * Lança IllegalArgumentException se não for um manifesto deste formato: em particular, um chunk de
     * registos decifrado com a mesma master key não passa por manifesto (a magia é outra).
     */
    static Catalog deManifesto(byte[] texto) {
        int fim = 0;
        while (fim < texto.length && texto[fim] != 0) {
            fim++;
        }
        String[] linhas = new String(texto, 0, fim, StandardCharsets.UTF_8).split("\n", -1);
        String[] cabecalho = linhas[0].split(";", -1);
        if (cabecalho.length != 5 || !cabecalho[0].equals(MAGIA_MANIFESTO)) {
            throw new IllegalArgumentException("não é um manifesto (falta a magia " + MAGIA_MANIFESTO + ")");
        }
        long versao;
        int rManifesto;
        int n;
        try {
            if (Integer.parseInt(cabecalho[1]) != FORMATO_MANIFESTO) {
                throw new IllegalArgumentException("formato de manifesto desconhecido: " + cabecalho[1]);
            }
            versao = Long.parseLong(cabecalho[2]);
            rManifesto = Integer.parseInt(cabecalho[3]);
            n = Integer.parseInt(cabecalho[4]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("cabeçalho do manifesto inválido: " + linhas[0], e);
        }
        // depois das n linhas fica a string vazia que se segue ao último '\n'
        if (n < 0 || linhas.length != n + 2 || !linhas[n + 1].isEmpty()) {
            throw new IllegalArgumentException("o manifesto anuncia " + n + " entradas e tem " + (linhas.length - 2));
        }
        Catalog catalogo = new Catalog(null, null, () -> rManifesto, (t, d) -> { });
        catalogo.versaoManifesto = versao;
        for (int i = 1; i <= n; i++) {
            EntradaCatalogo e = EntradaCatalogo.deLinha(linhas[i]);
            if (catalogo.entradas.putIfAbsent(e.chunkId, e) != null) {
                throw new IllegalArgumentException("chunkId repetido no manifesto: " + e.chunkId);
            }
        }
        return catalogo;
    }

    /** Versão que estava dentro do manifesto de onde este catálogo foi lido (0 nos outros). */
    synchronized long versaoManifesto() {
        return versaoManifesto;
    }

    /** R guardado no manifesto (ou o R atual, nos outros catálogos). */
    int r() {
        return r.getAsInt();
    }

    /**
     * Recuperação total: substitui o conteúdo deste catálogo pelo de outro (lido de um manifesto), sem o
     * gravar ainda: catalogo.txt só é escrito no fim da recuperação (ativarPersistencia), para que um
     * arranque interrompido a meio volte a fazer a recuperação total.
     */
    synchronized void restaurar(Catalog origem) {
        List<EntradaCatalogo> novas = origem.entradas();
        persistir = false;
        entradas.clear();
        novas.forEach(e -> entradas.put(e.chunkId, e));
        geracao++;
    }

    /** Fim da recuperação total: catalogo.txt volta a ser gravado a cada alteração, a começar já. */
    synchronized void ativarPersistencia() throws IOException {
        if (ficheiro == null) {
            return;
        }
        persistir = true;
        gravarAtomico();
    }

    // ---------------------------------------------------------------------------------------------
    // Gravação atómica
    // ---------------------------------------------------------------------------------------------

    /**
     * Marca o catálogo como alterado e chama gravarAtomico, com a falha registada como ERRO: o catálogo em
     * memória fica certo e a gravação seguinte volta a escrevê-lo inteiro, por isso uma falha pontual não
     * perde nada que já esteja em memória.
     */
    private void gravar() {
        geracao++;
        if (!persistir) {
            return;
        }
        try {
            gravarAtomico();
        } catch (IOException e) {
            evento.accept("ERRO", "catalogo;causa=" + Registo.limpar(e.toString()));
        }
    }

    /** Escreve o catálogo inteiro num temporário, força-o para o disco e move-o com ATOMIC_MOVE. */
    synchronized void gravarAtomico() throws IOException {
        if (ficheiro == null) {
            return;
        }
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
