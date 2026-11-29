package tpf;

/**
 * Parâmetros do arquivo. Cada um pode ser alterado com uma propriedade de sistema com o prefixo tpf.,
 * por exemplo -Dtpf.selagem=2000 ou -Dtpf.r=5. Um valor fora do intervalo aceite recusa o arranque.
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

    /** Número de cópias de cada chunk; -Dtpf.r=<n>. */
    public static final int R = (int) parametro("tpf.r", 3, 1, 1000);

    /** Mínimo absoluto de ACK válidos para um chunk ser DURAVEL; -Dtpf.wmin=<n>. */
    public static final int W_MIN = (int) parametro("tpf.wmin", 2, 1, 1000);

    /** Tempo que o líder espera pelos ACK de uma ronda de STORE; -Dtpf.ackTimeout=<ms>. */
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

    // Tópicos do pub/sub
    /** Tópico dirigido à réplica id: só ela o subscreve, só o líder publica nele. */
    public static String topicoReplica(String id) {
        return "tpf-r-" + id;
    }

    /** Difusão do líder para todas as réplicas (usado a partir do próximo sprint). */
    public static final String TOPICO_CTL = "tpf-ctl";

    /** Mensagens das réplicas para o líder: HB, INVENTARIO e ACK. */
    public static final String TOPICO_LIDER = "tpf-lider";

    static {
        if (SUSPEITA_MS >= MORTA_MS) {
            throw new IllegalArgumentException("SUSPEITA_MS (" + SUSPEITA_MS + ") tem de ser menor do que MORTA_MS ("
                    + MORTA_MS + ")");
        }
        if (BACKOFF_MIN_MS > BACKOFF_MAX_MS) {
            throw new IllegalArgumentException("BACKOFF_MIN_MS (" + BACKOFF_MIN_MS
                    + ") não pode ser maior do que BACKOFF_MAX_MS (" + BACKOFF_MAX_MS + ")");
        }
        if (acksDuravel(R) > R) {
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
