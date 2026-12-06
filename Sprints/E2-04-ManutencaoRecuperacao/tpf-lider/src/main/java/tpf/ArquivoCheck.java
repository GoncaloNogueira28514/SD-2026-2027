package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Ferramenta de análise offline, executada depois dos ensaios: só lê ficheiros.
 *
 * <pre>
 * ArquivoCheck &lt;pastaLider&gt; &lt;pastaReplica&gt;... [falhas.txt]
 *   pastaLider    tpf-lider: registos.log, catalogo.txt, eventos-lider.txt e, se existir, referencia/
 *                 com o registos.log e o eventos-lider.txt guardados ANTES de uma perda do disco do líder
 *   pastaReplica  tpf-replica/dados-&lt;id&gt; (o eventos-&lt;id&gt;.txt está na pasta acima)
 *   falhas.txt    linhas &lt;replica&gt;;&lt;instante em ms&gt; com as falhas provocadas
 * </pre>
 *
 * Secções do relatório: 1 durabilidade, 2 replicação final, 3 ocupação, 4 reparações (e alterações de R),
 * 5 zero-knowledge e 6 integridade. O relatório é escrito na consola e em
 * &lt;pastaLider&gt;/relatorio-arquivocheck.txt.
 */
public final class ArquivoCheck {

    private record Evento(long instante, String tipo, String detalhe) {
    }

    private record Falha(String replica, long instante) {
    }

    private static final DateTimeFormatter HORA = DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault());
    private static final int JANELA_ZK = 9; // "texto com mais de 8 caracteres"

    private final Path pastaLider;
    private final List<Path> pastasReplicas;
    private final Path ficheiroFalhas;
    private final StringBuilder out = new StringBuilder();

    private List<Registo> registosFinal;
    private List<Registo> registosReferencia;
    private List<Evento> eventos;          // eventos do líder: referência + final, sem repetidos, por instante
    private int r;

    ArquivoCheck(Path pastaLider, List<Path> pastasReplicas, Path ficheiroFalhas) {
        this.pastaLider = pastaLider;
        this.pastasReplicas = pastasReplicas;
        this.ficheiroFalhas = ficheiroFalhas;
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.err.println("Exemplo: ArquivoCheck . ../tpf-replica/dados-r1 ../tpf-replica/dados-r2 falhas.txt");
            System.exit(1);
        }
        Path lider = Path.of(args[0]);
        List<Path> replicas = new ArrayList<>();
        Path falhas = null;
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (Files.isDirectory(p)) {
                replicas.add(p);
            } else if (i == args.length - 1 && Files.isRegularFile(p)) {
                falhas = p;
            } else {
                System.err.println(p + " não é uma pasta de réplica nem o ficheiro de falhas (último argumento)");
                System.exit(1);
            }
        }
        String relatorio = new ArquivoCheck(lider, replicas, falhas).relatorio();
        System.out.print(relatorio);
        Path saida = lider.resolve("relatorio-arquivocheck.txt");
        Files.writeString(saida, relatorio, StandardCharsets.UTF_8);
        System.out.println("Relatório gravado em " + saida.toAbsolutePath());
    }

    String relatorio() throws IOException {
        registosFinal = lerRegistos(pastaLider.resolve(LeaderBot.REGISTOS_LOG));
        Path ref = pastaLider.resolve("referencia").resolve(LeaderBot.REGISTOS_LOG);
        registosReferencia = Files.exists(ref) ? lerRegistos(ref) : registosFinal;
        Set<String> linhas = new LinkedHashSet<>();
        linhas.addAll(lerLinhas(pastaLider.resolve("referencia").resolve(LeaderBot.EVENTOS)));
        linhas.addAll(lerLinhas(pastaLider.resolve(LeaderBot.EVENTOS)));
        eventos = new ArrayList<>();
        for (String linha : linhas) {
            String[] c = linha.split(";", 3);
            if (c.length == 3) {
                try {
                    eventos.add(new Evento(Long.parseLong(c[0]), c[1], c[2]));
                } catch (NumberFormatException e) {
                    // linha estranha: ignorada
                }
            }
        }
        eventos.sort(Comparator.comparingLong(Evento::instante));
        r = Integer.getInteger("tpf.r", Wire.R);
        for (Evento e : eventos) {
            if (e.tipo().equals("CONFIG") && e.detalhe().startsWith("r=")) {
                r = Integer.parseInt(e.detalhe().substring(2).split(";")[0]);
            }
        }

        out.append("ArquivoCheck — ").append(pastaLider.toAbsolutePath()).append('\n');
        out.append("Réplicas: ").append(pastasReplicas.size()).append(", R = ").append(r)
                .append(Files.exists(ref) ? ", referência: referencia/registos.log" : ", sem referência (usa o registos.log final)")
                .append(ficheiroFalhas == null ? "" : ", falhas: " + ficheiroFalhas).append("\n\n");
        durabilidade();
        replicacao();
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
        return out.toString();
    }

    // ---------------------------------------------------------------------------------------------
    // 1. Durabilidade
    // ---------------------------------------------------------------------------------------------

    private void durabilidade() {
        titulo("1. Durabilidade");
        Set<Long> presentes = new TreeSet<>();
        for (Registo reg : registosFinal) {
            if (!reg.autor().equals(Recovery.AUTOR_PERDIDO)) {
                presentes.add(reg.lsn());
            }
        }
        TreeMap<Long, long[]> selados = new TreeMap<>(); // lsnDe → {lsnAte, duravel?, instanteDuravel}
        Map<String, long[]> porChunk = new HashMap<>();
        Map<Long, Long> instanteRegisto = new HashMap<>();
        for (Evento e : eventos) {
            switch (e.tipo()) {
                case "SELADO" -> {
                    Map<String, String> d = pares(e.detalhe());
                    try {
                        long[] info = {Long.parseLong(d.get("lsnAte")), 0, 0};
                        selados.put(Long.parseLong(d.get("lsnDe")), info);
                        porChunk.put(d.get("chunkId"), info);
                    } catch (RuntimeException ignorado) {
                        // SELADO incompleto
                    }
                }
                case "DURAVEL" -> {
                    long[] info = porChunk.get(e.detalhe().trim());
                    if (info != null && info[1] == 0) {
                        info[1] = 1;
                        info[2] = e.instante();
                    }
                }
                case "REGISTO" -> {
                    String lsn = pares(e.detalhe()).get("lsn");
                    if (lsn != null) {
                        instanteRegisto.putIfAbsent(Long.parseLong(lsn), e.instante());
                    }
                }
                default -> { }
            }
        }
        TreeSet<Long> nuncaSelados = new TreeSet<>();
        TreeSet<Long> semDuravel = new TreeSet<>();
        TreeSet<Long> duraveisPerdidos = new TreeSet<>();
        for (Registo reg : registosReferencia) {
            if (presentes.contains(reg.lsn()) || reg.autor().equals(Recovery.AUTOR_PERDIDO)) {
                continue;
            }
            Map.Entry<Long, long[]> chunk = selados.floorEntry(reg.lsn());
            if (chunk == null || chunk.getValue()[0] < reg.lsn()) {
                nuncaSelados.add(reg.lsn());
            } else if (chunk.getValue()[1] == 0) {
                semDuravel.add(reg.lsn());
            } else {
                duraveisPerdidos.add(reg.lsn());
            }
        }
        int faltam = nuncaSelados.size() + semDuravel.size() + duraveisPerdidos.size();
        linha("Registos na referência: " + registosReferencia.size() + "; no registos.log final: " + presentes.size()
                + " (+" + (registosFinal.size() - presentes.size()) + " marcados como perdidos na recuperação)");
        linha("LSN da referência em falta no final: " + faltam);
        linha("  nunca selados (chunk aberto):     " + nuncaSelados.size() + lista(nuncaSelados));
        linha("  selados sem DURAVEL:              " + semDuravel.size() + lista(semDuravel));
        linha("  DURÁVEIS PERDIDOS:                " + duraveisPerdidos.size() + lista(duraveisPerdidos)
                + (duraveisPerdidos.isEmpty() ? "  (ok)" : "  <-- falha de durabilidade"));
        // tempo de cada registo até o seu chunk ficar DURAVEL
        List<Long> tempos = new ArrayList<>();
        for (Map.Entry<Long, Long> reg : instanteRegisto.entrySet()) {
            Map.Entry<Long, long[]> chunk = selados.floorEntry(reg.getKey());
            if (chunk != null && chunk.getValue()[0] >= reg.getKey() && chunk.getValue()[1] == 1) {
                tempos.add(chunk.getValue()[2] - reg.getValue());
            }
        }
        if (!tempos.isEmpty()) {
            double media = tempos.stream().mapToLong(Long::longValue).average().orElse(0);
            long max = tempos.stream().mapToLong(Long::longValue).max().orElse(0);
            linha(String.format(Locale.ROOT, "Tempo de um registo até DURAVEL: médio %.2f s, máximo %.2f s (%d registos)",
                    media / 1000, max / 1000.0, tempos.size()));
        }
        out.append('\n');
    }

    // ---------------------------------------------------------------------------------------------
    // 2. Replicação final
    // ---------------------------------------------------------------------------------------------

    private void replicacao() throws IOException {
        titulo("2. Replicação final");
        Map<String, Catalog.EntradaCatalogo> catalogo = new LinkedHashMap<>();
        Path ficheiroCatalogo = pastaLider.resolve(LeaderBot.CATALOGO);
        for (String linha : lerLinhas(ficheiroCatalogo)) {
            try {
                Catalog.EntradaCatalogo e = Catalog.EntradaCatalogo.deLinha(linha.strip());
                catalogo.put(e.chunkId, e);
            } catch (IllegalArgumentException e) {
                linha("linha inválida em catalogo.txt: " + e.getMessage());
            }
        }
        Map<String, TreeSet<String>> reais = new TreeMap<>();
        Map<String, TreeSet<String>> corrompidas = new TreeMap<>();
        for (Path pasta : pastasReplicas) {
            String id = idReplica(pasta);
            for (Path bin : chunks(pasta)) {
                String chunkId = bin.getFileName().toString().substring(0, 64);
                boolean valido = sha256(Files.readAllBytes(bin)).equals(chunkId)
                        && Files.exists(pasta.resolve(chunkId + ".hdr"));
                (valido ? reais : corrompidas).computeIfAbsent(chunkId, k -> new TreeSet<>()).add(id);
            }
        }
        Set<String> todos = new LinkedHashSet<>(catalogo.keySet());
        todos.addAll(reais.keySet());
        todos.addAll(corrompidas.keySet());
        int menos = 0;
        int igual = 0;
        int mais = 0;
        int diferentes = 0;
        int foraCatalogo = 0;
        linha(String.format("%-14s %-13s %-22s %-22s %s", "chunk", "LSN", "réplicas (de facto)", "catálogo", "notas"));
        for (String chunkId : todos) {
            Catalog.EntradaCatalogo e = catalogo.get(chunkId);
            Set<String> tem = reais.getOrDefault(chunkId, new TreeSet<>());
            Set<String> diz = e == null ? Set.of() : new TreeSet<>(e.replicas);
            List<String> notas = new ArrayList<>();
            if (e == null) {
                notas.add("fora do catálogo");
                foraCatalogo++;
            } else {
                int n = tem.size();
                if (n < r) {
                    menos++;
                } else if (n == r) {
                    igual++;
                } else {
                    mais++;
                }
                if (!tem.equals(diz)) {
                    diferentes++;
                    Set<String> soCatalogo = new TreeSet<>(diz);
                    soCatalogo.removeAll(tem);
                    Set<String> soReal = new TreeSet<>(tem);
                    soReal.removeAll(diz);
                    if (!soCatalogo.isEmpty()) {
                        notas.add("catálogo sem cópia real em " + soCatalogo);
                    }
                    if (!soReal.isEmpty()) {
                        notas.add("cópia não catalogada em " + soReal);
                    }
                }
            }
            if (corrompidas.containsKey(chunkId)) {
                notas.add("CORROMPIDA em " + corrompidas.get(chunkId));
            }
            linha(String.format("%-14s %-13s %-22s %-22s %s", chunkId.substring(0, 12) + "…",
                    e == null ? "?" : e.lsnDe + "-" + e.lsnAte, tem, diz, String.join("; ", notas)));
        }
        linha("Chunks no catálogo: " + catalogo.size() + " — com menos de R cópias reais: " + menos + ", exatamente R: "
                + igual + ", mais de R: " + mais + " (R = " + r + ")");
        linha("Chunks em que o catálogo difere das pastas: " + diferentes + "; chunks fora do catálogo: " + foraCatalogo
                + "; ficheiros corrompidos: " + corrompidas.values().stream().mapToInt(Set::size).sum());
        out.append('\n');
    }

    // ---------------------------------------------------------------------------------------------
    // 3. Ocupação
    // ---------------------------------------------------------------------------------------------

    private void ocupacao() throws IOException {
        titulo("3. Ocupação");
        List<Double> percentagens = new ArrayList<>();
        for (Path pasta : pastasReplicas) {
            String id = idReplica(pasta);
            long usados = 0;
            for (Path bin : chunks(pasta)) {
                usados += Files.size(bin);
            }
            long quota = 0;
            int recusas = 0;
            for (String linha : lerLinhas(ficheiroEventosReplica(pasta))) {
                String[] c = linha.split(";", 3);
                if (c.length == 3 && c[1].equals("ARRANQUE")) {
                    String q = pares(c[2]).get("quota");
                    if (q != null) {
                        quota = Long.parseLong(q);
                    }
                } else if (c.length == 3 && c[1].equals("QUOTA")) {
                    recusas++;
                }
            }
            double pct = quota > 0 ? 100.0 * usados / quota : 0;
            percentagens.add(pct);
            linha(String.format(Locale.ROOT, "%-8s usados %10d B  quota %10d B  %6.2f %%%s%s", id, usados, quota, pct,
                    recusas > 0 ? "  STORE recusados por QUOTA: " + recusas : "",
                    quota > 0 && usados > quota ? "  <-- QUOTA EXCEDIDA" : ""));
        }
        double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variancia = percentagens.stream().mapToDouble(p -> (p - media) * (p - media)).average().orElse(0);
        linha(String.format(Locale.ROOT, "Ocupação média %.2f %%, desvio-padrão %.2f pontos percentuais", media,
                Math.sqrt(variancia)));
        // volume selado até ao primeiro SUBREPLICADO (ensaio 11(b))
        long volume = 0;
        for (Evento e : eventos) {
            if (e.tipo().equals("SUBREPLICADO")) {
                linha(String.format(Locale.ROOT, "Volume selado até ao 1.º SUBREPLICADO (%s): %.2f MB", hora(e.instante()),
                        volume / (1024.0 * 1024)));
                break;
            }
            if (e.tipo().equals("SELADO")) {
                String bin = pares(e.detalhe()).get("bin");
                volume += bin == null ? 0 : Long.parseLong(bin);
            }
        }
        out.append('\n');
    }

    // ---------------------------------------------------------------------------------------------
    // 4. Reparações e alterações de R
    // ---------------------------------------------------------------------------------------------

    private void reparacoes() throws IOException {
        titulo("4. Reparações");
        List<Falha> falhas = new ArrayList<>();
        if (ficheiroFalhas != null) {
            for (String linha : lerLinhas(ficheiroFalhas)) {
                String[] c = linha.strip().split(";");
                if (c.length == 2) {
                    falhas.add(new Falha(c[0], Long.parseLong(c[1].strip())));
                }
            }
            falhas.sort(Comparator.comparingLong(Falha::instante));
        }
        if (falhas.isEmpty()) {
            linha("(sem falhas.txt: só o total de reparações) REPARACAO: " + contar("REPARACAO") + ", EXCESSO: "
                    + contar("EXCESSO") + ", REMOVIDO: " + contar("REMOVIDO"));
        }
        for (int i = 0; i < falhas.size(); i++) {
            Falha f = falhas.get(i);
            long limite = i + 1 < falhas.size() ? falhas.get(i + 1).instante() : Long.MAX_VALUE;
            Long morta = primeiro(ev -> ev.instante() >= f.instante() && ev.instante() < limite
                    && (ev.tipo().equals("MORTA") && ev.detalhe().equals(f.replica())));
            linha("Falha de " + f.replica() + " às " + hora(f.instante()) + ":");
            if (morta == null) {
                linha("  não foi declarada MORTA antes da falha seguinte (reinício curto: SUSPEITA não repara)");
                continue;
            }
            // REGRESSO (INVENTARIO com a réplica MORTA) ou, se o líder já for outro, a passagem MORTA -> VIVA
            Long regresso = primeiro(ev -> ev.instante() > morta && ev.instante() < limite
                    && ((ev.tipo().equals("REGRESSO") && ev.detalhe().startsWith(f.replica() + ";"))
                    || (ev.tipo().equals("ESTADO") && ev.detalhe().equals(f.replica() + " MORTA -> VIVA"))));
            long fim = regresso != null ? regresso : limite;
            Set<String> pares = new LinkedHashSet<>();
            Set<String> chunks = new LinkedHashSet<>();
            Long primeiraReparacao = null;
            for (Evento ev : eventos) {
                if (ev.instante() >= morta && ev.instante() < fim && ev.tipo().equals("REPARACAO")) {
                    String[] c = ev.detalhe().split(";");
                    if (c.length == 3) {
                        pares.add(c[0] + " " + c[2]);
                        chunks.add(c[0]);
                        if (primeiraReparacao == null) {
                            primeiraReparacao = ev.instante();
                        }
                    }
                }
            }
            Long ultimoAck = null;
            for (Evento ev : eventos) {
                if (ev.instante() >= morta && ev.instante() < limite && ev.tipo().equals("ACK") && pares.contains(ev.detalhe())) {
                    ultimoAck = ev.instante();
                }
            }
            int removidos = 0;
            if (regresso != null) {
                for (Evento ev : eventos) {
                    if (ev.instante() >= regresso && ev.instante() < limite && ev.tipo().equals("REMOVIDO")
                            && ev.detalhe().endsWith(";excesso")) {
                        removidos++;
                    }
                }
            }
            linha("  MORTA às " + hora(morta) + " (+" + seg(morta - f.instante()) + " depois da falha)");
            linha("  1.ª REPARACAO: " + (primeiraReparacao == null ? "nenhuma"
                    : hora(primeiraReparacao) + " (+" + seg(primeiraReparacao - f.instante()) + ")"));
            linha("  último ACK das reparações: " + (ultimoAck == null ? "nenhum"
                    : hora(ultimoAck) + " (+" + seg(ultimoAck - f.instante()) + "; duração MORTA → último ACK "
                    + seg(ultimoAck - morta) + ")"));
            linha("  chunks reparados: " + chunks.size() + (regresso == null ? "" : "; REGRESSO às " + hora(regresso)
                    + ", cópias removidas por excesso: " + removidos));
        }
        // convergência depois de cada /config r
        List<Evento> configs = eventos.stream().filter(e -> e.tipo().equals("CONFIG")).toList();
        for (int i = 0; i < configs.size(); i++) {
            Evento c = configs.get(i);
            long limite = i + 1 < configs.size() ? configs.get(i + 1).instante() : Long.MAX_VALUE;
            Set<String> pares = new LinkedHashSet<>();
            long ultimo = -1;
            int nReparacoes = 0;
            int nRemocoes = 0;
            for (Evento ev : eventos) {
                if (ev.instante() <= c.instante() || ev.instante() >= limite) {
                    continue;
                }
                if (ev.tipo().equals("REPARACAO")) {
                    String[] p = ev.detalhe().split(";");
                    if (p.length == 3) {
                        pares.add(p[0] + " " + p[2]);
                    }
                    nReparacoes++;
                    ultimo = ev.instante();
                } else if (ev.tipo().equals("REMOVIDO") && ev.detalhe().endsWith(";excesso")) {
                    nRemocoes++;
                    ultimo = ev.instante();
                } else if (ev.tipo().equals("ACK") && pares.contains(ev.detalhe())) {
                    ultimo = ev.instante();
                }
            }
            linha("/config " + c.detalhe().split(";")[0].replace("=", " ") + " às " + hora(c.instante()) + ": "
                    + nReparacoes + " reparações, " + nRemocoes + " remoções; convergência "
                    + (ultimo < 0 ? "imediata (nada a fazer)" : "em " + seg(ultimo - c.instante())));
        }
        out.append('\n');
    }

    // ---------------------------------------------------------------------------------------------
    // 5. Zero-knowledge
    // ---------------------------------------------------------------------------------------------

    private void zeroKnowledge() throws IOException {
        titulo("5. Zero-knowledge");
        // todas as janelas de 9 bytes dos textos, autores e canais: chave = 8 primeiros bytes, valor = 9.º byte
        Map<Long, long[]> janelas = new HashMap<>();
        Set<Registo> todos = new LinkedHashSet<>(registosReferencia);
        todos.addAll(registosFinal);
        for (Registo reg : todos) {
            for (String campo : new String[] {reg.texto(), reg.autor(), reg.canal()}) {
                byte[] b = campo.getBytes(StandardCharsets.UTF_8);
                for (int i = 0; i + JANELA_ZK <= b.length; i++) {
                    long chave = 0;
                    for (int k = 0; k < 8; k++) {
                        chave = (chave << 8) | (b[i + k] & 0xff);
                    }
                    int nono = b[i + 8] & 0xff;
                    janelas.computeIfAbsent(chave, x -> new long[4])[nono >>> 6] |= 1L << (nono & 63);
                }
            }
        }
        int ficheiros = 0;
        long ocorrencias = 0;
        List<String> exemplos = new ArrayList<>();
        for (Path pasta : pastasReplicas) {
            List<Path> lista;
            try (Stream<Path> s = Files.walk(pasta)) {
                lista = s.filter(Files::isRegularFile).toList();
            }
            for (Path ficheiro : lista) {
                ficheiros++;
                byte[] b = Files.readAllBytes(ficheiro);
                long chave = 0;
                for (int i = 0; i < b.length; i++) {
                    if (i >= 8) {
                        int nono = b[i] & 0xff;
                        long[] bits = janelas.get(chave);
                        if (bits != null && (bits[nono >>> 6] & (1L << (nono & 63))) != 0) {
                            ocorrencias++;
                            if (exemplos.size() < 10) {
                                exemplos.add(pasta.relativize(ficheiro) + " @" + (i - 8) + ": \""
                                        + new String(b, i - 8, JANELA_ZK, StandardCharsets.UTF_8) + "\"");
                            }
                        }
                    }
                    chave = (chave << 8) | (b[i] & 0xff);
                }
            }
        }
        linha("Ficheiros analisados nas pastas das réplicas: " + ficheiros + "; janelas de " + JANELA_ZK
                + " bytes de texto do registos.log: " + janelas.size());
        linha("Ocorrências de texto em claro: " + ocorrencias + (ocorrencias == 0 ? "  (ok)" : "  <-- FUGA DE TEXTO"));
        exemplos.forEach(e -> linha("  " + e));
        out.append('\n');
    }

    // ---------------------------------------------------------------------------------------------
    // 6. Integridade
    // ---------------------------------------------------------------------------------------------

    private void integridade() {
        titulo("6. Integridade");
        Map<String, int[]> porReplica = new TreeMap<>(); // {INTEGRIDADE, POSSE_FALHOU, EM-FALTA}
        List<String> detalhe = new ArrayList<>();
        int posseOk = 0;
        for (Evento e : eventos) {
            int indice = switch (e.tipo()) {
                case "INTEGRIDADE" -> 0;
                case "POSSE_FALHOU" -> 1;
                case "EM-FALTA" -> 2;
                default -> -1;
            };
            if (e.tipo().equals("POSSE")) {
                posseOk++;
            }
            if (indice < 0) {
                continue;
            }
            String[] c = e.detalhe().split(";");
            String replica = c.length > 1 ? c[1] : "?";
            porReplica.computeIfAbsent(replica, k -> new int[3])[indice]++;
            detalhe.add("  " + hora(e.instante()) + " " + e.tipo() + " " + (c[0].length() > 12 ? c[0].substring(0, 12) + "…" : c[0])
                    + " em " + replica + (c.length > 2 ? " (" + c[2] + ")" : ""));
        }
        if (porReplica.isEmpty()) {
            linha("Nenhum evento INTEGRIDADE, POSSE_FALHOU ou EM-FALTA.");
        }
        porReplica.forEach((replica, n) -> linha(String.format("%-8s INTEGRIDADE %d, POSSE_FALHOU %d, EM-FALTA (INVENTARIO) %d",
                replica, n[0], n[1], n[2])));
        linha("Desafios de posse respondidos corretamente: " + posseOk);
        detalhe.forEach(this::linha);
        out.append('\n');
    }

    // ---------------------------------------------------------------------------------------------
    // Utilitários
    // ---------------------------------------------------------------------------------------------

    private static List<Registo> lerRegistos(Path ficheiro) throws IOException {
        List<Registo> registos = new ArrayList<>();
        for (String linha : lerLinhas(ficheiro)) {
            try {
                registos.add(Registo.deLinha(linha.endsWith("\r") ? linha.substring(0, linha.length() - 1) : linha));
            } catch (IllegalArgumentException e) {
                // linha incompleta (escrita interrompida): não conta
            }
        }
        return registos;
    }

    private static List<String> lerLinhas(Path ficheiro) throws IOException {
        if (!Files.isRegularFile(ficheiro)) {
            return List.of();
        }
        List<String> linhas = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (!linha.isBlank()) {
                linhas.add(linha);
            }
        }
        return linhas;
    }

    /** Os &lt;chunkId&gt;.bin de uma pasta de réplica (sem o manifesto.bin nem temporários). */
    private static List<Path> chunks(Path pasta) throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.filter(p -> p.getFileName().toString().matches("[0-9a-f]{64}\\.bin")).sorted().toList();
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    private static String idReplica(Path pasta) {
        String nome = pasta.toAbsolutePath().normalize().getFileName().toString();
        return nome.startsWith("dados-") ? nome.substring("dados-".length()) : nome;
    }

    private static Path ficheiroEventosReplica(Path pasta) {
        Path absoluta = pasta.toAbsolutePath().normalize();
        return absoluta.resolveSibling("eventos-" + idReplica(pasta) + ".txt");
    }

    /** "a=1;b=2" → {a: 1, b: 2}. */
    private static Map<String, String> pares(String detalhe) {
        Map<String, String> mapa = new HashMap<>();
        for (String campo : detalhe.split(";")) {
            int igual = campo.indexOf('=');
            if (igual > 0) {
                mapa.put(campo.substring(0, igual), campo.substring(igual + 1));
            }
        }
        return mapa;
    }

    private Long primeiro(java.util.function.Predicate<Evento> condicao) {
        for (Evento e : eventos) {
            if (condicao.test(e)) {
                return e.instante();
            }
        }
        return null;
    }

    private long contar(String tipo) {
        return eventos.stream().filter(e -> e.tipo().equals(tipo)).count();
    }

    private static String sha256(byte[] dados) {
        try {
            return ChunkCrypto.sha256Hex(dados);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String lista(Collection<Long> lsns) {
        return lsns.isEmpty() ? "" : "  (" + Recovery.intervalos(lsns) + ")";
    }

    private static String hora(long instante) {
        return HORA.format(Instant.ofEpochMilli(instante));
    }

    private static String seg(long ms) {
        return String.format(Locale.ROOT, "%.1f s", ms / 1000.0);
    }

    private void titulo(String texto) {
        out.append(texto).append('\n').append("-".repeat(texto.length())).append('\n');
    }

    private void linha(String texto) {
        out.append(texto).append('\n');
    }
}
