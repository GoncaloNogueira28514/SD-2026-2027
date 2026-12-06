package tpf;

/**
 * Detetor de falhas de uma réplica, por heartbeats. Cada réplica tem o seu, dentro do ReplicaRegistry.
 *
 * <pre>
 *            HB                 sem HB há SUSPEITA_MS          sem HB há MORTA_MS
 *   (qualquer) ──► VIVA ─────────────────────────► SUSPEITA ─────────────────────► MORTA
 *                    ▲                                 │                             │
 *                    └───────────── HB ────────────────┴──────────── HB ─────────────┘
 * </pre>
 *
 * <p>É um detetor de falhas não fiável (como todos num sistema assíncrono): uma réplica SUSPEITA pode
 * estar só lenta ou com a rede atrasada, por isso continua candidata à colocação e as suas cópias
 * continuam a contar para R. Só MORTA a exclui e desencadeia reparações.
 *
 * <p>E2-04: mede também o atraso médio dos heartbeats (média exponencial de quanto cada HB chegou
 * depois do esperado, intervalo − PERIODO_HB_MS). É o "tempo de resposta dos últimos heartbeats" usado
 * pela recuperação para pedir cada chunk primeiro à réplica mais pontual.
 *
 * <p>O tempo é recebido como argumento (agora, em ms de um relógio monotónico) para o monitor poder ser
 * testado sem esperar. Os métodos são synchronized por segurança, mas no líder só são chamados com o
 * monitor do ReplicaRegistry adquirido.
 */
final class HeartbeatMonitor {

    enum Estado { VIVA, SUSPEITA, MORTA }

    /** Peso do heartbeat mais recente na média exponencial do atraso. */
    private static final double PESO = 0.3;

    private final long suspeitaMs;
    private final long mortaMs;
    private final long periodoMs;
    private Estado estado;
    private long ultimoHb;
    private boolean recebeuHb;
    private double atrasoMedio;

    /** Monitor de uma réplica ainda sem heartbeats (por exemplo, registada mas desligada): começa MORTA. */
    HeartbeatMonitor(long suspeitaMs, long mortaMs, long agora) {
        this(suspeitaMs, mortaMs, Wire.PERIODO_HB_MS, agora);
    }

    HeartbeatMonitor(long suspeitaMs, long mortaMs, long periodoMs, long agora) {
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
        this.periodoMs = periodoMs;
        this.estado = Estado.MORTA;
        this.ultimoHb = agora - mortaMs;
    }

    /** Chegou um heartbeat: a réplica fica VIVA. Devolve o estado anterior. */
    synchronized Estado onHeartbeat(long agora) {
        Estado antigo = estado;
        if (recebeuHb && antigo != Estado.MORTA) { // depois de MORTA o intervalo não mede a pontualidade
            long atraso = Math.max(0, (agora - ultimoHb) - periodoMs);
            atrasoMedio = (1 - PESO) * atrasoMedio + PESO * atraso;
        }
        recebeuHb = true;
        ultimoHb = agora;
        estado = Estado.VIVA;
        return antigo;
    }

    /** Aplica SUSPEITA_MS e MORTA_MS ao silêncio desde o último heartbeat. Devolve o estado anterior. */
    synchronized Estado atualizar(long agora) {
        Estado antigo = estado;
        long silencio = agora - ultimoHb;
        if (silencio >= mortaMs) {
            estado = Estado.MORTA;
        } else if (silencio >= suspeitaMs && estado == Estado.VIVA) {
            estado = Estado.SUSPEITA;
        }
        return antigo;
    }

    synchronized Estado estado() {
        return estado;
    }

    /** Milissegundos desde o último heartbeat. */
    synchronized long silencio(long agora) {
        return agora - ultimoHb;
    }

    /** Instante (relógio monotónico) do último heartbeat. */
    synchronized long ultimoHb() {
        return ultimoHb;
    }

    /** Já recebeu algum heartbeat desde que o líder arrancou. */
    synchronized boolean recebeuHb() {
        return recebeuHb;
    }

    /** Média exponencial do atraso dos heartbeats em relação a PERIODO_HB_MS, em ms (0 = pontual). */
    synchronized double atrasoMedio() {
        return atrasoMedio;
    }
}
