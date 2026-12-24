package io.github.ncitakovic.raftkv.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class LoadRunnerTest {

    private static final long MS = 1_000_000;

    @Test
    void onlyOperationsStartedInTheMeasuredPeriodCount() throws Exception {
        AtomicLong clock = new AtomicLong();
        // Every operation takes exactly 1 ms of the fake clock; every 10th fails.
        LoadRunner.Result r = LoadRunner.run(1, Duration.ofMillis(10), Duration.ofMillis(100), (client, seq) -> {
            clock.addAndGet(MS);
            if (seq % 10 == 9) {
                throw new IllegalStateException("refused");
            }
        }, clock::get);

        // Operations 10..109 start at 10..109 ms: 100 measured, of which 10 failed.
        assertEquals(90, r.ok());
        assertEquals(10, r.failed());
        assertEquals(MS, r.latencies().max());
        assertEquals(MS, r.latencies().percentile(50));
        assertEquals(900.0, r.perSecond(), 1e-9);
        assertEquals(1, r.clients());
        assertEquals(Map.of("IllegalStateException refused", 10L), r.failures());
    }

    @Test
    void everyClientWorksOnItsOwnThread() throws Exception {
        AtomicLong clock = new AtomicLong();
        Set<Integer> clients = ConcurrentHashMap.newKeySet();
        Set<String> threads = ConcurrentHashMap.newKeySet();
        CyclicBarrier firstCalls = new CyclicBarrier(4); // the fake clock only moves once all four have begun
        LoadRunner.Result r = LoadRunner.run(4, Duration.ZERO, Duration.ofMillis(1000), (client, seq) -> {
            if (seq == 0) {
                firstCalls.await();
            }
            clients.add(client);
            threads.add(Thread.currentThread().getName());
            clock.addAndGet(MS);
        }, clock::get);

        assertEquals(Set.of(0, 1, 2, 3), clients);
        assertEquals(4, threads.size());
        assertTrue(r.ok() >= 1000 && r.ok() <= 1000 + 4, "the clock moves 1 ms per operation: " + r.ok());
        assertEquals(r.ok(), r.latencies().count());
    }

    @Test
    void refusesAnEmptyRun() {
        assertThrows(IllegalArgumentException.class,
                () -> LoadRunner.run(0, Duration.ZERO, Duration.ofSeconds(1), (c, s) -> {}, System::nanoTime));
        assertThrows(IllegalArgumentException.class,
                () -> LoadRunner.run(1, Duration.ZERO, Duration.ZERO, (c, s) -> {}, System::nanoTime));
    }
}
