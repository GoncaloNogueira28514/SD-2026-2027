package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** ReplicaRegistry e HeartbeatMonitor: estados por heartbeats e reserva atómica. */
class ReplicaRegistryTest {

    private final AtomicLong relogio = new AtomicLong(1_000_000);
    private final List<String> eventos = Collections.synchronizedList(new ArrayList<>());
    private final ReplicaRegistry registry =
            new ReplicaRegistry((t, d) -> eventos.add(t + " " + d), relogio::get, 6000, 10000);

    @Test
    void vivaSuspeitaMortaEVoltaAViva() {
        registry.onHeartbeat("r1", 0, 1000);
        assertEquals(HeartbeatMonitor.Estado.VIVA, registry.estado("r1"));

        relogio.addAndGet(5999);
        registry.atualizarEstados();
        assertEquals(HeartbeatMonitor.Estado.VIVA, registry.estado("r1"));

        relogio.addAndGet(1); // 6000 ms sem HB: 3 heartbeats falhados
        registry.atualizarEstados();
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, registry.estado("r1"));

        relogio.addAndGet(4000); // 10000 ms sem HB: 5 heartbeats falhados
        registry.atualizarEstados();
        assertEquals(HeartbeatMonitor.Estado.MORTA, registry.estado("r1"));

        registry.onHeartbeat("r1", 0, 1000);
        assertEquals(HeartbeatMonitor.Estado.VIVA, registry.estado("r1"));
        // E2-04: as transições para SUSPEITA e MORTA também dão um evento próprio (usado pelo ArquivoCheck)
        assertEquals(List.of("ESTADO r1 MORTA -> VIVA", "ESTADO r1 VIVA -> SUSPEITA", "SUSPEITA r1",
                "ESTADO r1 SUSPEITA -> MORTA", "MORTA r1", "ESTADO r1 MORTA -> VIVA"), eventos);
    }

    @Test
    void registadaSemHeartbeatComecaMortaENaoECandidata() {
        registry.conhecer("r1");
        assertEquals(HeartbeatMonitor.Estado.MORTA, registry.estado("r1"));
        assertTrue(registry.reserveAndChoose("c", 10, 3, Set.of()).isEmpty());
    }

    @Test
    void suspeitaContinuaCandidataMortaNao() {
        long grande = 100L << 20;
        registry.onHeartbeat("suspeita", 0, grande);
        relogio.addAndGet(7000);
        registry.onHeartbeat("viva", 0, grande);
        registry.atualizarEstados();
        assertEquals(HeartbeatMonitor.Estado.SUSPEITA, registry.estado("suspeita"));
        assertEquals(Set.of("suspeita", "viva"), Set.copyOf(registry.reserveAndChoose("c1", 10, 3, Set.of())));

        relogio.addAndGet(4000); // suspeita: 11 s sem HB; viva: 4 s
        registry.atualizarEstados();
        assertEquals(HeartbeatMonitor.Estado.MORTA, registry.estado("suspeita"));
        assertEquals(List.of("viva"), registry.reserveAndChoose("c2", 10, 3, Set.of()));
    }

    @Test
    void reservaConfirmacaoELibertacao() {
        long tamanho = 1000;
        registry.onHeartbeat("r1", 0, 1L << 20);
        long livreInicial = registry.livre("r1");

        assertEquals(List.of("r1"), registry.reserveAndChoose("c", tamanho, 1, Set.of()));
        assertEquals(livreInicial - tamanho, registry.livre("r1"));
        assertEquals(tamanho, registry.reservados("r1"));

        registry.confirmarReserva("r1", tamanho); // ACK: passa de reservados para usados
        assertEquals(0, registry.reservados("r1"));
        assertEquals(livreInicial - tamanho, registry.livre("r1"));

        registry.reserveAndChoose("d", tamanho, 1, Set.of());
        registry.libertar("r1", tamanho); // ACK_TIMEOUT: a reserva desaparece
        assertEquals(livreInicial - tamanho, registry.livre("r1"));
    }

    /**
     * Critério de aceitação: dois chunks selados ao mesmo tempo nunca ultrapassam o espaço livre. A réplica
     * só tem espaço para um chunk; 32 threads pedem-no ao mesmo tempo e só uma o pode receber.
     */
    @Test
    void reserveAndChooseEAtomico() throws InterruptedException {
        long tamanho = 10_000;
        registry.onHeartbeat("pequena", 0, tamanho + Wire.MARGEM_BYTES + tamanho / 2);
        int threads = 32;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch partida = new CountDownLatch(1);
        AtomicInteger escolhida = new AtomicInteger();
        for (int i = 0; i < threads; i++) {
            String chunk = "chunk-" + i;
            pool.execute(() -> {
                try {
                    partida.await();
                } catch (InterruptedException e) {
                    return;
                }
                if (!registry.reserveAndChoose(chunk, tamanho, 1, Set.of()).isEmpty()) {
                    escolhida.incrementAndGet();
                }
            });
        }
        partida.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        assertEquals(1, escolhida.get());
        assertTrue(registry.livre("pequena") >= 0);
    }

    @Test
    void removidaDeixaDeSerCandidata() {
        registry.onHeartbeat("r1", 0, 1L << 30);
        assertTrue(registry.remover("r1"));
        assertTrue(registry.reserveAndChoose("c", 10, 3, Set.of()).isEmpty());
        assertTrue(eventos.contains("ESTADO r1 VIVA -> REMOVIDA"));
    }
}
