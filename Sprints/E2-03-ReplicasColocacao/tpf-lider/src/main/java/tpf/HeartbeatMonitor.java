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
 * estar só lenta ou com a rede atrasada, por isso continua candidata à colocação. Só MORTA a exclui.
 *
 * <p>O tempo é recebido como argumento (agora, em ms de um relógio monotónico) para o monitor poder ser
 * testado sem esperar. Os métodos são synchronized por segurança, mas no líder só são chamados com o
 * monitor do ReplicaRegistry adquirido.
 */
final class HeartbeatMonitor {

    enum Estado { VIVA, SUSPEITA, MORTA }

    private final long suspeitaMs;
    private final long mortaMs;
    private Estado estado;
    private long ultimoHb;

    /** Monitor de uma réplica ainda sem heartbeats (por exemplo, registada mas desligada): começa MORTA. */
    HeartbeatMonitor(long suspeitaMs, long mortaMs, long agora) {
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
        this.estado = Estado.MORTA;
        this.ultimoHb = agora - mortaMs;
    }

    /** Chegou um heartbeat: a réplica fica VIVA. Devolve o estado anterior. */
    synchronized Estado onHeartbeat(long agora) {
        Estado antigo = estado;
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
}
