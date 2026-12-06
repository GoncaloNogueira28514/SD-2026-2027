package tpf;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Parâmetros e protocolo do arquivo, partilhados pelo líder e pela réplica: o ficheiro é igual nos dois
 * projetos (tpf-lider e tpf-replica). Cada parâmetro pode ser alterado com uma propriedade de sistema com
 * o prefixo tpf., por exemplo -Dtpf.selagem=2000 ou -Dtpf.r=5. Um valor fora do intervalo aceite recusa o
 * arranque.
 *
 * <p>As mensagens são texto, com campos separados por ';' e bytes em Base64. Cada uma é um record com
 * encode() e decode(String); decode lança IllegalArgumentException se a mensagem estiver mal formada.
 */
public final class Wire {

    // ---------------------------------------------------------------------------------------------
    // Caminho de escrita local (E2-02)
    // ---------------------------------------------------------------------------------------------

    /** O chunk aberto é selado quando o seu tamanho serializado chega a este valor; -Dtpf.chunkMax=<bytes>. */
    public static final int CHUNK_MAX_BYTES = (int) parametro("tpf.chunkMax", 65536, 1, Integer.MAX_VALUE);

    /** O chunk serializado é completado com padding até um múltiplo deste valor; -Dtpf.pad=<bytes>. */
    public static final int PAD_BYTES = (int) parametro("tpf.pad", 4096, 1, Integer.MAX_VALUE);

    /** Tempo máximo entre o primeiro registo de um chunk e a sua selagem; -Dtpf.selagem=<ms>. */
    public static final long SELAGEM_MS = parametro("tpf.selagem", 5000, 1, Long.MAX_VALUE);

    // ---------------------------------------------------------------------------------------------
    // Comunicação líder–réplicas (E2-03)
    // ---------------------------------------------------------------------------------------------

    /** Porto TCP onde o PubSubHub aceita as ligações WebSocket das réplicas; -Dtpf.porto=<porto>. */
    public static final int PORTO = (int) parametro("tpf.porto", 8765, 1, 65535);

    /** Período dos heartbeats das réplicas; -Dtpf.hb=<ms>. */
    public static final long PERIODO_HB_MS = parametro("tpf.hb", 2000, 1, Long.MAX_VALUE);

    /** Sem heartbeats durante este tempo (3 falhados), a réplica fica SUSPEITA; -Dtpf.suspeita=<ms>. */
    public static final long SUSPEITA_MS = parametro("tpf.suspeita", 6000, 1, Long.MAX_VALUE);

    /** Sem heartbeats durante este tempo (5 falhados), a réplica fica MORTA; -Dtpf.morta=<ms>. */
    public static final long MORTA_MS = parametro("tpf.morta", 10000, 1, Long.MAX_VALUE);

    /** Validade de um token de /replica-token (10 min); -Dtpf.tokenValidade=<ms>. */
    public static final long TOKEN_VALIDADE_MS = parametro("tpf.tokenValidade", 600000, 1, Long.MAX_VALUE);

    /** Número de cópias de cada chunk no arranque; -Dtpf.r=<n>. Desde o E2-04 pode mudar com /config r. */
    public static final int R = (int) parametro("tpf.r", 3, 1, 1000);

    /** Mínimo absoluto de ACK válidos para um chunk ser DURAVEL; -Dtpf.wmin=<n>. */
    public static final int W_MIN = (int) parametro("tpf.wmin", 2, 1, 1000);

    /** Tempo que o líder espera pelos ACK de uma ronda de STORE (e por DATA e POSSE); -Dtpf.ackTimeout=<ms>. */
    public static final long ACK_TIMEOUT_MS = parametro("tpf.ackTimeout", 4000, 1, Long.MAX_VALUE);

    /** Número máximo de rondas de STORE por chunk, contando com a primeira; -Dtpf.maxRondas=<n>. */
    public static final int MAX_RONDAS = (int) parametro("tpf.maxRondas", 3, 1, 1000);

    /** Folga exigida além do tamanho do chunk para uma réplica ser candidata; -Dtpf.margem=<bytes>. */
    public static final long MARGEM_BYTES = parametro("tpf.margem", 65536, 0, Long.MAX_VALUE);

    /** Expoente do espaço livre no score da colocação; -Dtpf.alfa=<real ≥ 0>. */
    public static final double ALFA = parametroReal("tpf.alfa", 1.0);

    /** Intervalos mínimo e máximo do backoff exponencial das réplicas; -Dtpf.backoffMin / -Dtpf.backoffMax. */
    public static final long BACKOFF_MIN_MS = parametro("tpf.backoffMin", 1000, 1, Long.MAX_VALUE);
    public static final long BACKOFF_MAX_MS = parametro("tpf.backoffMax", 30000, 1, Long.MAX_VALUE);

    // ---------------------------------------------------------------------------------------------
    // Manutenção da replicação, manifesto e recuperação (E2-04)
    // ---------------------------------------------------------------------------------------------

    /** Período do reconciliador (Reconciler.ronda); -Dtpf.reconciliacao=<ms>. */
    public static final long RECONCILIACAO_MS = parametro("tpf.reconciliacao", 5000, 1, Long.MAX_VALUE);

    /**
     * Período máximo entre dois manifestos, mesmo sem alterações ao catálogo; -Dtpf.manifesto=<ms>.
     * Valor do grupo: 30000. Um catálogo alterado é publicado logo na ronda seguinte do reconciliador (no
     * máximo RECONCILIACAO_MS depois), por isso este período só serve de rede de segurança: ver o README.
     */
    public static final long MANIFESTO_MS = parametro("tpf.manifesto", 30000, 1, Long.MAX_VALUE);

    /** Tempo durante o qual a recuperação total recolhe manifestos; -Dtpf.esperaManifesto=<ms>. */
    public static final long ESPERA_MANIFESTO_MS = parametro("tpf.esperaManifesto", 10000, 1, Long.MAX_VALUE);

    /** Máximo de chunks reparados em cada ronda do reconciliador; -Dtpf.reparacoes=<n>. */
    public static final int REPARACOES_POR_RONDA = (int) parametro("tpf.reparacoes", 20, 1, 1_000_000);

    /** Desafios de posse pré-calculados por chunk, no momento da selagem. */
    public static final int DESAFIOS_POR_CHUNK = 8;

    /** Bytes de cada desafio de posse (um intervalo aleatório do .bin). */
    public static final int DESAFIO_BYTES = 1024;

    /**
     * Acrescento do grupo: período da anti-entropia periódica, em que o líder pede INVENTARIO? dirigido a
     * cada réplica viva para detetar chunks apagados sem a réplica falhar; -Dtpf.inventario=<ms>.
     */
    public static final long INVENTARIO_MS = parametro("tpf.inventario", 30000, 1, Long.MAX_VALUE);

    /**
     * Acrescento do grupo: cópias lidas por inteiro (FETCH) e verificadas pelo hash e pela tag em cada ronda
     * do reconciliador, em rotação por todas as cópias; 0 desliga; -Dtpf.verificacoes=<n>. Os desafios de
     * posse só cobrem 8 KB de cada chunk, por isso quase nunca apanham um único byte alterado.
     */
    public static final int VERIFICACOES_POR_RONDA = (int) parametro("tpf.verificacoes", 1, 0, 1000);

    /**
     * Falha injetada para os ensaios (-Dtpf.falha=...). No líder: sem-reserva, id-claro, so-vivas,
     * primeiro-manifesto e nonce-zero (falhas 1, 2, 4, 5 e 6). A réplica tem as suas (ReplicaService).
     */
    public static final String FALHA = System.getProperty("tpf.falha", "").strip();

    // Tópicos do pub/sub
    /** Tópico dirigido à réplica id: só ela o subscreve, só o líder publica nele. */
    public static String topicoReplica(String id) {
        return "tpf-r-" + id;
    }

    /** Difusão do líder para todas as réplicas: MANIFESTO? e INVENTARIO? na recuperação total. */
    public static final String TOPICO_CTL = "tpf-ctl";

    /** Mensagens das réplicas para o líder: HB, INVENTARIO, ACK, DATA, MANIFESTO e POSSE. */
    public static final String TOPICO_LIDER = "tpf-lider";

    /** Prefixo da mensagem assinada na PROVA: "tpf-registo|" + id + "|" + nonceB64. */
    public static final String PREFIXO_PROVA = "tpf-registo|";

    /** Pedido usado no INVENTARIO espontâneo que a réplica envia depois de cada ligação. */
    public static final String PEDIDO_ESPONTANEO = "0";

    private static final String FORMATO_ID = "[\\w-]{1,64}";
    private static final String FORMATO_CHUNK = "[0-9a-f]{64}";

    static {
        if (SUSPEITA_MS >= MORTA_MS) {
            throw new IllegalArgumentException("SUSPEITA_MS (" + SUSPEITA_MS + ") tem de ser menor do que MORTA_MS ("
                    + MORTA_MS + ")");
        }
        if (BACKOFF_MIN_MS > BACKOFF_MAX_MS) {
            throw new IllegalArgumentException("BACKOFF_MIN_MS (" + BACKOFF_MIN_MS
                    + ") não pode ser maior do que BACKOFF_MAX_MS (" + BACKOFF_MAX_MS + ")");
        }
        if (!rValido(R)) {
            throw new IllegalArgumentException("com R=" + R + " e W_MIN=" + W_MIN + " seriam precisos "
                    + acksDuravel(R) + " ACK, mais do que as R cópias: nenhum chunk ficaria DURAVEL");
        }
    }

    private Wire() {
    }

    /** Maioria de r cópias: ⌊r/2⌋+1. Não é uma constante, porque depende de r. */
    public static int maioria(int r) {
        return r / 2 + 1;
    }

    /** ACK válidos necessários para DURAVEL: max(W_MIN, ⌊r/2⌋+1), ou seja 2 com r=3 e 3 com r=5. */
    public static int acksDuravel(int r) {
        return Math.max(W_MIN, maioria(r));
    }

    /** Um valor de R é aceite se um chunk com R cópias conseguir ficar DURAVEL. */
    public static boolean rValido(int r) {
        return r >= 1 && acksDuravel(r) <= r;
    }

    /** A falha injetada nome está ativa (-Dtpf.falha=nome). */
    public static boolean falha(String nome) {
        return FALHA.equals(nome);
    }

    /** Tipo de uma mensagem: o texto antes do primeiro ';'. */
    public static String tipo(String mensagem) {
        int i = mensagem.indexOf(';');
        return i < 0 ? mensagem : mensagem.substring(0, i);
    }

    // ---------------------------------------------------------------------------------------------
    // Mensagens entre o líder e as réplicas
    // ---------------------------------------------------------------------------------------------

    /** STORE;&lt;chunkId&gt;;&lt;hdrB64&gt;;&lt;binB64&gt; — líder → tpf-r-&lt;id&gt; (E2-03; também na reparação). */
    public record Store(String chunkId, byte[] hdr, byte[] bin) {
        public String encode() {
            return "STORE;" + chunkId + ";" + b64(hdr) + ";" + b64(bin);
        }

        public static Store decode(String m) {
            String[] c = campos(m, "STORE", 4);
            return new Store(validarChunk(c[1]), deB64(c[2]), deB64(c[3]));
        }
    }

    /** ACK;&lt;replica&gt;;&lt;chunkId&gt;;&lt;sha256&gt; — réplica → tpf-lider, só depois de gravar (E2-03). */
    public record Ack(String replica, String chunkId, String sha256) {
        public String encode() {
            return "ACK;" + replica + ";" + chunkId + ";" + sha256;
        }

        public static Ack decode(String m) {
            String[] c = campos(m, "ACK", 4);
            return new Ack(id(c[1]), c[2], c[3]);
        }
    }

    /** HB;&lt;replica&gt;;&lt;usados&gt;;&lt;quota&gt;;&lt;versaoManifesto&gt; — réplica → tpf-lider a cada PERIODO_HB_MS. */
    public record Hb(String replica, long usados, long quota, long versaoManifesto) {
        public String encode() {
            return "HB;" + replica + ";" + usados + ";" + quota + ";" + versaoManifesto;
        }

        public static Hb decode(String m) {
            String[] c = campos(m, "HB", 5);
            return new Hb(id(c[1]), naoNegativo(c[2]), naoNegativo(c[3]), naoNegativo(c[4]));
        }
    }

    /** FETCH;&lt;pedido&gt;;&lt;chunkId&gt; — líder → tpf-r-&lt;id&gt;. */
    public record Fetch(String pedido, String chunkId) {
        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String m) {
            String[] c = campos(m, "FETCH", 3);
            return new Fetch(id(c[1]), validarChunk(c[2]));
        }
    }

    /**
     * DATA;&lt;replica&gt;;&lt;pedido&gt;;&lt;chunkId&gt;;&lt;versaoChave&gt;;&lt;salt&gt;;&lt;nonce&gt;;&lt;dados&gt; —
     * réplica → tpf-lider, resposta a FETCH. A réplica não verifica nem corrige o que devolve.
     */
    public record Data(String replica, String pedido, String chunkId, int versaoChave, byte[] salt, byte[] nonce,
                       byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";" + b64(salt) + ";"
                    + b64(nonce) + ";" + b64(dados);
        }

        public static Data decode(String m) {
            String[] c = campos(m, "DATA", 8);
            return new Data(id(c[1]), id(c[2]), validarChunk(c[3]), inteiro(c[4]), deB64(c[5]), deB64(c[6]), deB64(c[7]));
        }
    }

    /** DELETE;&lt;chunkId&gt; — líder → tpf-r-&lt;id&gt;. */
    public record Delete(String chunkId) {
        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String m) {
            String[] c = campos(m, "DELETE", 2);
            return new Delete(validarChunk(c[1]));
        }
    }

    /**
     * MANIFESTO;&lt;versao&gt;;&lt;chunkId&gt;;&lt;versaoChave&gt;;&lt;salt&gt;;&lt;nonce&gt;;&lt;dados&gt; — líder →
     * tpf-r-&lt;id&gt; (guardar) e réplica → tpf-lider (resposta a MANIFESTO?). dados é o catálogo cifrado com
     * ChunkCrypto e chunkId é o SHA-256 de dados.
     */
    public record Manifesto(long versao, String chunkId, int versaoChave, byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" + b64(salt) + ";" + b64(nonce)
                    + ";" + b64(dados);
        }

        public static Manifesto decode(String m) {
            String[] c = campos(m, "MANIFESTO", 7);
            return new Manifesto(naoNegativo(c[1]), validarChunk(c[2]), inteiro(c[3]), deB64(c[4]), deB64(c[5]), deB64(c[6]));
        }
    }

    /** MANIFESTO?;&lt;pedido&gt; — líder → tpf-ctl, na recuperação total. */
    public record PedidoManifesto(String pedido) {
        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static PedidoManifesto decode(String m) {
            return new PedidoManifesto(id(campos(m, "MANIFESTO?", 2)[1]));
        }
    }

    /** INVENTARIO?;&lt;pedido&gt; — líder → tpf-r-&lt;id&gt; (anti-entropia) ou tpf-ctl (recuperação total). */
    public record PedidoInventario(String pedido) {
        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static PedidoInventario decode(String m) {
            return new PedidoInventario(id(campos(m, "INVENTARIO?", 2)[1]));
        }
    }

    /**
     * INVENTARIO;&lt;replica&gt;;&lt;pedido&gt;;&lt;n&gt;;&lt;chunkId&gt;,&lt;chunkId&gt;,... — réplica → tpf-lider, em
     * resposta a INVENTARIO? e, espontaneamente (pedido "0"), depois de cada ligação autenticada.
     */
    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public Inventario {
            chunkIds = List.copyOf(chunkIds);
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }

        public static Inventario decode(String m) {
            String[] c = campos(m, "INVENTARIO", 5);
            long n = naoNegativo(c[3]);
            List<String> ids = new ArrayList<>();
            if (!c[4].isEmpty()) {
                for (String id : c[4].split(",", -1)) {
                    ids.add(validarChunk(id));
                }
            }
            if (ids.size() != n) {
                throw new IllegalArgumentException("INVENTARIO anuncia " + n + " chunks e tem " + ids.size());
            }
            return new Inventario(id(c[1]), id(c[2]), ids);
        }
    }

    /** POSSE?;&lt;pedido&gt;;&lt;chunkId&gt;;&lt;inicio&gt;;&lt;comprimento&gt;;&lt;nonce&gt; — líder → tpf-r-&lt;id&gt;. */
    public record PedidoPosse(String pedido, String chunkId, long inicio, int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + b64(nonce);
        }

        public static PedidoPosse decode(String m) {
            String[] c = campos(m, "POSSE?", 6);
            return new PedidoPosse(id(c[1]), validarChunk(c[2]), naoNegativo(c[3]), inteiro(c[4]), deB64(c[5]));
        }
    }

    /** POSSE;&lt;replica&gt;;&lt;pedido&gt;;&lt;sha256(nonce || bytes)&gt; — réplica → tpf-lider. */
    public record Posse(String replica, String pedido, String resposta) {
        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + resposta;
        }

        public static Posse decode(String m) {
            String[] c = campos(m, "POSSE", 4);
            return new Posse(id(c[1]), id(c[2]), c[3]);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Utilitários do protocolo
    // ---------------------------------------------------------------------------------------------

    /** Divide a mensagem em exatamente n campos e confere o tipo (o primeiro campo). */
    private static String[] campos(String mensagem, String tipo, int n) {
        if (mensagem == null) {
            throw new IllegalArgumentException("mensagem nula");
        }
        String[] c = mensagem.split(";", -1);
        if (!c[0].equals(tipo)) {
            throw new IllegalArgumentException("esperada uma mensagem " + tipo + ", recebida " + c[0]);
        }
        if (c.length != n) {
            throw new IllegalArgumentException(tipo + " tem " + n + " campos, recebidos " + c.length);
        }
        return c;
    }

    /** Um chunkId é um SHA-256 em hexadecimal minúsculo: também impede caminhos como ../../x nas réplicas. */
    static String validarChunk(String valor) {
        if (!valor.matches(FORMATO_CHUNK)) {
            throw new IllegalArgumentException("chunkId inválido: " + abreviar(valor));
        }
        return valor;
    }

    private static String id(String valor) {
        if (!valor.matches(FORMATO_ID)) {
            throw new IllegalArgumentException("identificador inválido: " + abreviar(valor));
        }
        return valor;
    }

    private static long naoNegativo(String valor) {
        long n = Long.parseLong(valor); // NumberFormatException é uma IllegalArgumentException
        if (n < 0) {
            throw new IllegalArgumentException("valor negativo: " + n);
        }
        return n;
    }

    private static int inteiro(String valor) {
        long n = naoNegativo(valor);
        if (n > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("valor demasiado grande: " + n);
        }
        return (int) n;
    }

    static String b64(byte[] dados) {
        return Base64.getEncoder().encodeToString(dados);
    }

    static byte[] deB64(String texto) {
        return Base64.getDecoder().decode(texto); // IllegalArgumentException se não for Base64
    }

    private static String abreviar(String valor) {
        return valor.length() <= 80 ? valor : valor.substring(0, 80) + "…";
    }

    /** Valor de -D&lt;propriedade&gt;, ou o valor por omissão; recusa o que não for um inteiro entre minimo e maximo. */
    private static long parametro(String propriedade, long omissao, long minimo, long maximo) {
        String valor = System.getProperty(propriedade);
        if (valor == null) {
            return omissao;
        }
        try {
            long numero = Long.parseLong(valor.trim());
            if (numero >= minimo && numero <= maximo) {
                return numero;
            }
        } catch (NumberFormatException e) {
            // tratado a seguir, com a mesma mensagem
        }
        throw new IllegalArgumentException("-D" + propriedade + " tem de ser um inteiro entre " + minimo + " e "
                + maximo + " (recebido: \"" + valor + "\")");
    }

    /** Como parametro, mas para um número real finito e não negativo. */
    private static double parametroReal(String propriedade, double omissao) {
        String valor = System.getProperty(propriedade);
        if (valor == null) {
            return omissao;
        }
        try {
            double numero = Double.parseDouble(valor.trim());
            if (numero >= 0 && Double.isFinite(numero)) {
                return numero;
            }
        } catch (NumberFormatException e) {
            // tratado a seguir, com a mesma mensagem
        }
        throw new IllegalArgumentException("-D" + propriedade + " tem de ser um número real não negativo (recebido: \""
                + valor + "\")");
    }
}
