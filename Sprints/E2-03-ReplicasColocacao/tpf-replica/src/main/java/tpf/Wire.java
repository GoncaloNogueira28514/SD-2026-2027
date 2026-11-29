package tpf;

/**
 * Parâmetros da réplica, com os mesmos nomes de propriedade do líder (por exemplo -Dtpf.hb=1000).
 * Um valor fora do intervalo aceite recusa o arranque.
 */
public final class Wire {

    /** Período dos heartbeats; -Dtpf.hb=<ms>. */
    public static final long PERIODO_HB_MS = parametro("tpf.hb", 2000);

    /** Backoff exponencial das religações: começa em BACKOFF_MIN_MS e duplica até BACKOFF_MAX_MS. */
    public static final long BACKOFF_MIN_MS = parametro("tpf.backoffMin", 1000);
    public static final long BACKOFF_MAX_MS = parametro("tpf.backoffMax", 30000);

    /** Tópico dirigido a esta réplica (STORE): só ela o pode subscrever. */
    public static String topicoReplica(String id) {
        return "tpf-r-" + id;
    }

    /** Difusão do líder para todas as réplicas (usado a partir do próximo sprint). */
    public static final String TOPICO_CTL = "tpf-ctl";

    /** Tópico onde a réplica publica para o líder: HB, INVENTARIO e ACK. */
    public static final String TOPICO_LIDER = "tpf-lider";

    /** Prefixo da mensagem assinada na PROVA: "tpf-registo|" + id + "|" + nonceB64. */
    public static final String PREFIXO_PROVA = "tpf-registo|";

    static {
        if (BACKOFF_MIN_MS > BACKOFF_MAX_MS) {
            throw new IllegalArgumentException("BACKOFF_MIN_MS não pode ser maior do que BACKOFF_MAX_MS");
        }
    }

    private Wire() {
    }

    private static long parametro(String propriedade, long omissao) {
        String valor = System.getProperty(propriedade);
        if (valor == null) {
            return omissao;
        }
        try {
            long numero = Long.parseLong(valor.trim());
            if (numero >= 1) {
                return numero;
            }
        } catch (NumberFormatException e) {
            // tratado a seguir, com a mesma mensagem
        }
        throw new IllegalArgumentException("-D" + propriedade + " tem de ser um inteiro positivo (recebido: \"" + valor + "\")");
    }
}
