package io.github.ncitakovic.raftkv.bench;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.function.LongSupplier;

/**
 * Closed-loop load: {@code clients} threads, each doing one operation after another, with no pause,
 * for a warm-up and then a measured period. Only operations that <i>start</i> in the measured period
 * count. Time comes from an injected nanosecond clock, so unit tests need no real waiting.
 */
public final class LoadRunner {

    /** One operation of client {@code client}; its {@code seq}-th. Throwing means it failed. */
    @FunctionalInterface
    public interface Op {
        void call(int client, long seq) throws Exception;
    }

    /**
     * What the measured period gave.
     *
     * @param failures how many measured operations failed, by kind: the exception's class and the
     *     start of its message up to the first colon (for gRPC, the status code)
     */
    public record Result(int clients, long ok, long failed, long measuredNanos, Latencies latencies,
            Map<String, Long> failures) {

        public Result(int clients, long ok, long failed, long measuredNanos, Latencies latencies) {
            this(clients, ok, failed, measuredNanos, latencies, Map.of());
        }


        /** Successful operations per second of the measured period. */
        public double perSecond() {
            return ok * 1e9 / measuredNanos;
        }
    }

    private LoadRunner() {}

    public static Result run(int clients, Duration warmup, Duration measured, Op op, LongSupplier nanoClock)
            throws InterruptedException {
        if (clients < 1 || warmup.isNegative() || measured.isNegative() || measured.isZero()) {
            throw new IllegalArgumentException("clients " + clients + ", warm-up " + warmup + ", measured " + measured);
        }
        CountDownLatch ready = new CountDownLatch(clients);
        CountDownLatch go = new CountDownLatch(1);
        long[] window = new long[2]; // measureFrom, end: set before go opens
        Latencies[] latencies = new Latencies[clients];
        long[] failed = new long[clients];
        List<Map<String, Long>> kinds = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            int client = c;
            latencies[c] = new Latencies();
            Map<String, Long> myKinds = new TreeMap<>();
            kinds.add(myKinds);
            threads.add(Thread.ofPlatform().name("bench-client-" + c).start(() -> {
                ready.countDown();
                try {
                    go.await(); // every client starts together
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                long measureFrom = window[0];
                long end = window[1];
                for (long seq = 0; ; seq++) {
                    long begin = nanoClock.getAsLong();
                    if (begin >= end) {
                        return;
                    }
                    Exception error = null;
                    try {
                        op.call(client, seq);
                    } catch (Exception e) {
                        error = e;
                    }
                    long done = nanoClock.getAsLong();
                    if (begin >= measureFrom) {
                        if (error == null) {
                            latencies[client].add(done - begin);
                        } else {
                            failed[client]++;
                            myKinds.merge(kind(error), 1L, Long::sum);
                        }
                    }
                }
            }));
        }
        ready.await();
        window[0] = nanoClock.getAsLong() + warmup.toNanos();
        window[1] = window[0] + measured.toNanos();
        go.countDown(); // happens-before every client's await returning
        for (Thread t : threads) {
            t.join();
        }
        Latencies all = new Latencies();
        long failures = 0;
        Map<String, Long> allKinds = new TreeMap<>();
        for (int c = 0; c < clients; c++) {
            all.addAll(latencies[c]);
            failures += failed[c];
            kinds.get(c).forEach((k, n) -> allKinds.merge(k, n, Long::sum));
        }
        return new Result(clients, all.count(), failures, measured.toNanos(), all, allKinds);
    }

    static String kind(Exception e) {
        String message = e.getMessage() == null ? "" : e.getMessage();
        int colon = message.indexOf(':');
        return e.getClass().getSimpleName() + (message.isEmpty() ? "" : " " + (colon < 0 ? message : message.substring(0, colon)));
    }
}
