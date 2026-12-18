package io.github.ncitakovic.raftkv.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.ncitakovic.raftkv.chaos.ChaosClient.Outcome;
import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker.Result;
import io.github.ncitakovic.raftkv.history.Operation;
import io.github.ncitakovic.raftkv.history.Operation.Kind;
import io.github.ncitakovic.raftkv.log.LogEntry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Milestone 4, step 5: a real 3-node cluster in Docker ({@link DockerCluster}) under real faults,
 * with concurrent {@link ChaosClient}s. Runs only with {@code ./mvnw verify -Pchaos}.
 *
 * <p><b>Rounds.</b> Each fault ({@code docker kill} + start, {@code docker pause} / unpause, cut off
 * from the Raft network / reconnected) hits either the leader or a random node (a random minority of
 * one). One round, on fresh keys:
 *
 * <ol>
 *   <li>{@value #CLIENTS} clients write and read (following the leader), and one pinned reader per
 *       node reads only from that node, for {@value #FAULT_AT_MS} ms;
 *   <li>the fault, for {@value #FAULT_FOR_MS} ms; the clients keep going;
 *   <li>the fault is healed; the clients go on for another {@value #AFTER_HEAL_MS} ms, then stop;
 *   <li>a final read of every key, through whichever node leads.
 * </ol>
 *
 * <p><b>Every round must show:</b> the history is linearizable; every acknowledged write is still
 * readable at the end (the final value of its key is that write or one that may have come after
 * it); and once the cluster is quiet, all three Raft logs are identical.
 *
 * <p><b>Measured, not asserted</b> (real time on a laptop or a CI runner): how long no write was
 * acknowledged across the fault (see {@link #measure}), and the longest such stretch of the round.
 * Both include the client's side: a client waiting on a frozen leader gives up only at its
 * {@code DEADLINE}.
 *
 * <p><b>Real time.</b> This is the one test that waits in real time: it measures a real cluster, whose
 * clock cannot be injected. All waiting goes through {@link #pause}.
 */
class DockerChaosIT {

    static final int CLIENTS = 4;
    static final int KEYS = 24;
    /**
     * Attempts per key and round by the {@value #CLIENTS} clients; with the pinned readers' successful
     * reads (a few per key) and the final read, a key stays below the checker's limit of 100.
     */
    static final int ATTEMPTS_PER_KEY = 80;
    static final long FAULT_AT_MS = 3_000;
    static final long FAULT_FOR_MS = 5_000;
    static final long AFTER_HEAL_MS = 5_000;
    static final Duration DEADLINE = Duration.ofSeconds(2);
    static final long THINK_MS = 30;
    static final long PINNED_THINK_MS = 100;

    enum Fault { KILL, PAUSE, DISCONNECT }

    enum Target { LEADER, RANDOM_NODE }

    private static DockerCluster cluster;
    private static final List<String> REPORT = new ArrayList<>();

    @TempDir
    static Path workDir;

    static Stream<Arguments> rounds() {
        return Stream.of(Fault.values())
                .flatMap(f -> Stream.of(Target.values()).map(t -> Arguments.of(f, t)));
    }

    @BeforeAll
    static void startCluster() {
        cluster = new DockerCluster(List.of("a", "b", "c"), Path.of("target", "raftkv.jar"));
        cluster.start();
        awaitLeader(Duration.ofSeconds(30));
    }

    @AfterAll
    static void stopCluster() {
        if (cluster != null) {
            cluster.close();
        }
        System.out.println("DockerChaosIT measurements:\n  " + String.join("\n  ", REPORT));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("rounds")
    void historyStaysLinearizableUnderFault(Fault fault, Target target) throws Exception {
        String round = fault + "-" + target;
        History history = ChaosClient.monotonicHistory();
        Map<String, AtomicInteger> attempts = new HashMap<>();
        for (int k = 0; k < KEYS; k++) {
            attempts.put(key(round, k), new AtomicInteger());
        }
        AtomicBoolean stop = new AtomicBoolean();
        ExecutorService pool = Executors.newFixedThreadPool(CLIENTS + 3);
        String victim = null;
        String hit = null;
        long faultStart = -1;
        long faultEnd = -1;
        try {
            List<Future<?>> clients = new ArrayList<>();
            for (int i = 0; i < CLIENTS; i++) {
                ChaosClient client = new ChaosClient(round + "-c" + i, cluster.channels(), history, DEADLINE, 5,
                        Duration.ofMillis(100), DockerChaosIT::pause);
                Random random = new Random(i);
                clients.add(pool.submit(() -> work(client, random, round, attempts, stop)));
            }
            // One pinned reader per node: it reads from that node only, whatever the answer. If a cut-off
            // leader still answered reads (without confirming it leads), its reader would see stale values.
            for (String id : cluster.ids()) {
                ChaosClient pinned = ChaosClient.pinned(round + "-pinned-" + id, id, cluster.channels().get(id),
                        history, DEADLINE, DockerChaosIT::pause);
                Random random = new Random(id.hashCode());
                clients.add(pool.submit(() -> readPinned(pinned, random, round, stop)));
            }

            pause(FAULT_AT_MS);
            victim = target == Target.LEADER
                    ? awaitLeader(Duration.ofSeconds(10))
                    : cluster.ids().get(new Random(round.hashCode()).nextInt(cluster.ids().size()));
            String leaderBefore = target == Target.LEADER ? victim : cluster.leader().orElse("?");
            hit = victim + (victim.equals(leaderBefore) ? ", the leader" : ", a follower; leader " + leaderBefore);
            faultStart = history.now();
            inject(fault, victim);
            faultEnd = history.now(); // the fault took effect somewhere between the two
            pause(FAULT_FOR_MS);
            // The fault must have taken effect: a leader that was killed, paused or cut off is replaced.
            String leaderDuring = cluster.leader().orElse("none");
            hit += "; leader during the fault " + leaderDuring;
            if (victim.equals(leaderBefore)) {
                String v = victim;
                assertTrue(!leaderDuring.equals(v) && !leaderDuring.equals("none"),
                        () -> round + ": the fault on leader " + v + " did not take effect, leader during it: "
                                + leaderDuring + "\n" + cluster.tailOfLogs(15));
            }
            if (fault == Fault.DISCONNECT) {
                // Cut off from its peers only: clients must still reach it, or a stale leader could not
                // show itself to them.
                String v = victim;
                assertTrue(cluster.reachableByClients(v),
                        () -> round + ": node " + v + " was cut off from its peers but clients cannot reach it either");
            }
            heal(fault, victim);
            victim = null;
            pause(AFTER_HEAL_MS);
            stop.set(true);
            for (Future<?> client : clients) {
                client.get(2, TimeUnit.MINUTES);
            }
        } finally {
            stop.set(true);
            pool.shutdownNow();
            if (victim != null) {
                heal(fault, victim); // the round failed half-way: leave the cluster whole for the next one
            }
        }

        // Final read of every key, through whichever node leads.
        awaitLeader(Duration.ofSeconds(30));
        ChaosClient reader = new ChaosClient(round + "-final", cluster.channels(), history, DEADLINE, 50,
                Duration.ofMillis(200), DockerChaosIT::pause);
        Map<String, String> finalValues = new HashMap<>();
        for (int k = 0; k < KEYS; k++) {
            ChaosClient.Result read = reader.get(key(round, k));
            assertEquals(Outcome.OK, read.outcome(), () -> "final read failed; " + cluster.tailOfLogs(30));
            finalValues.put(key(round, k), read.value());
        }

        List<Operation> ops = history.operations();
        Result result = LinearizabilityChecker.check(ops);
        assertTrue(result.linearizable(), () -> round + ": " + result);
        assertAcknowledgedWritesReadable(ops, finalValues);
        long acked = ops.stream().filter(op -> op.kind() == Kind.WRITE && op.outcome() == Operation.Outcome.OK).count();
        assertTrue(acked >= 20, () -> round + ": vacuous history, only " + acked + " acknowledged writes");
        assertLogsAgree();

        REPORT.add(round + " (hit " + hit + "): " + measure(ops, faultStart, faultEnd));
    }

    /** A pinned reader's loop: a read of a random key every {@value #PINNED_THINK_MS} ms. */
    private static void readPinned(ChaosClient client, Random random, String round, AtomicBoolean stop) {
        while (!stop.get()) {
            client.get(key(round, random.nextInt(KEYS)));
            pause(PINNED_THINK_MS);
        }
    }

    /** One client's loop: half reads, half writes, on keys that still have attempts left. */
    private static void work(ChaosClient client, Random random, String round, Map<String, AtomicInteger> attempts,
            AtomicBoolean stop) {
        while (!stop.get()) {
            String key = key(round, random.nextInt(KEYS));
            if (attempts.get(key).incrementAndGet() > ATTEMPTS_PER_KEY) {
                if (attempts.values().stream().allMatch(a -> a.get() > ATTEMPTS_PER_KEY)) {
                    return;
                }
                continue;
            }
            ChaosClient.Result result = random.nextBoolean() ? client.get(key) : client.put(key);
            // A retried operation used more attempts than counted above; count them too.
            attempts.get(key).addAndGet(result.attempts() - 1);
            pause(THINK_MS);
        }
    }

    private static String key(String round, int k) {
        return round + "-k" + k;
    }

    private static void inject(Fault fault, String id) {
        switch (fault) {
            case KILL -> cluster.kill(id);
            case PAUSE -> cluster.pause(id);
            case DISCONNECT -> cluster.disconnect(id);
        }
    }

    private static void heal(Fault fault, String id) {
        switch (fault) {
            case KILL -> cluster.restart(id);
            case PAUSE -> cluster.unpause(id);
            case DISCONNECT -> cluster.reconnect(id);
        }
    }

    /**
     * Every acknowledged write is readable at the end: the final value of its key is that write, or a
     * write that may have taken effect after it (one not finished before it was called). No deletes
     * are used, so "absent" is allowed only if no write to the key was acknowledged.
     */
    private static void assertAcknowledgedWritesReadable(List<Operation> ops, Map<String, String> finalValues) {
        Map<String, Operation> writeOf = new HashMap<>();
        for (Operation op : ops) {
            if (op.kind() == Kind.WRITE) {
                writeOf.put(op.value(), op);
            }
        }
        for (Operation acked : ops) {
            if (acked.kind() != Kind.WRITE || acked.outcome() != Operation.Outcome.OK) {
                continue;
            }
            String value = finalValues.get(acked.key());
            if (value == null) {
                fail("acknowledged write " + acked + " is lost: the final read of " + acked.key() + " is absent");
            }
            Operation last = writeOf.get(value);
            if (last.returnSeq() < acked.callSeq()) {
                fail("acknowledged write " + acked + " is lost: the final read returns " + last
                        + ", which finished before it was called");
            }
        }
    }

    /** Once the cluster is quiet, the leader brings every log to the same entries. */
    private void assertLogsAgree() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        Map<String, List<LogEntry>> logs;
        while (true) {
            logs = cluster.logs(workDir);
            if (logs.values().stream().distinct().count() == 1) {
                return;
            }
            if (System.nanoTime() > deadline) {
                break;
            }
            pause(500);
        }
        Map<String, String> summary = new HashMap<>();
        logs.forEach((id, entries) -> summary.put(id, entries.size() + " entries, last "
                + (entries.isEmpty() ? "-" : entries.getLast())));
        fail("logs still differ after 20 s of quiet: " + summary);
    }

    /**
     * The stretch without an acknowledged write that covers the fault: from the last write acknowledged
     * before the Docker call started to the first one acknowledged after it returned. The fault took
     * effect somewhere during the call, which takes from a few to a few hundred ms on Docker Desktop,
     * so the real window lies between this stretch minus the call and the stretch itself. Measuring
     * from the end of the call instead would be wrong: a killed leader's followers may already be
     * electing a new one by the time the call returns. Also reported: the longest stretch of the round.
     */
    private static String measure(List<Operation> ops, long faultStart, long faultEnd) {
        List<Long> acks = ops.stream()
                .filter(op -> op.kind() == Kind.WRITE && op.outcome() == Operation.Outcome.OK)
                .map(Operation::returnTime)
                .sorted()
                .toList();
        long lastBefore = acks.stream().filter(t -> t < faultStart).reduce((x, y) -> y).orElse(faultStart);
        Optional<Long> firstAfter = acks.stream().filter(t -> t > faultEnd).findFirst();
        long longestGap = 0;
        for (int i = 1; i < acks.size(); i++) {
            longestGap = Math.max(longestGap, acks.get(i) - acks.get(i - 1));
        }
        return "no acknowledged write for " + firstAfter.map(t -> (t - lastBefore) + " ms").orElse("the rest of the round")
                + " across the fault (the Docker call took " + (faultEnd - faultStart) + " ms); longest stretch in the round "
                + longestGap + " ms; acknowledged writes " + acks.size();
    }

    private static String awaitLeader(Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        while (System.nanoTime() < deadline) {
            Optional<String> leader = cluster.leader();
            if (leader.isPresent()) {
                return leader.get();
            }
            pause(200);
        }
        throw new AssertionError("no leader after " + max + "\n" + cluster.tailOfLogs(30));
    }

    /** All real-time waiting of the chaos tests. */
    static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
