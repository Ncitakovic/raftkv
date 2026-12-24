package io.github.ncitakovic.raftkv.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.ncitakovic.raftkv.chaos.ChaosChecks.Workload;
import io.github.ncitakovic.raftkv.chaos.ChaosClient.Outcome;
import io.github.ncitakovic.raftkv.chaos.KubeCluster.Pod;
import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker.Result;
import io.github.ncitakovic.raftkv.history.Operation;
import io.github.ncitakovic.raftkv.log.LogEntry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Milestone 5, step 3: the RaftKV StatefulSet on Kubernetes ({@link KubeCluster}) under the faults
 * Kubernetes itself causes, with the clients and the checker of milestone 4. Runs only with
 * {@code ./mvnw verify -Pk8s}, against a cluster that already runs {@code deploy/k8s} (for kind:
 * {@code deploy/kind/up.sh}).
 *
 * <p><b>Rounds</b>, in this order, each on fresh keys:
 *
 * <ol>
 *   <li>{@link Round#DELETE_LEADER}: {@code kubectl delete pod} of the leader;
 *   <li>{@link Round#DELETE_RANDOM_POD}: the same for a random pod;
 *   <li>{@link Round#ROLLING_RESTART}: {@code kubectl rollout restart}, every pod replaced one at a time;
 *   <li>{@link Round#DRAIN_LEADER_NODE}: {@code kubectl drain} of the leader pod's node; the pod cannot
 *       move (its volume is local to that node, and the other nodes each hold a member), so it stays
 *       {@code Pending} for {@value #DRAIN_HOLD_MS} ms, until the node is uncordoned;
 *   <li>{@link Round#DELETE_ALL_PODS}: every pod deleted at once.
 * </ol>
 *
 * <p>In each: {@value #CLIENTS} clients that follow the leader and one pinned reader per pod work for
 * {@value #FAULT_AT_MS} ms; the fault; the clients go on until all pods are ready again and then for
 * {@value #AFTER_HEAL_MS} ms; a final read of every key through the leader.
 *
 * <p><b>Every round must show:</b> the fault took effect (a deleted or drained leader is replaced by
 * another pod; every pod the fault hits comes back as a new pod); the history is linearizable; every
 * acknowledged write is readable at the end; at least 20 acknowledged writes, and one after the cluster
 * was whole again (the clients did not run out of work during the fault); once quiet, the three Raft
 * logs are identical. After {@link Round#DELETE_ALL_PODS} additionally: every key of the earlier rounds
 * still has its final value.
 *
 * <p><b>Measured, not asserted</b> (real time, through {@code kubectl port-forward}): the stretch without
 * an acknowledged write across the fault, the longest one in the round, and how long until all pods were
 * ready again.
 */
class KubernetesIT {

    static final int CLIENTS = 4;
    /** The highest log base seen at the end of the previous round. */
    private static long highestBase;
    /** More keys than the Docker rounds: these rounds are longer, and a key must stay below the checker's 100. */
    static final int KEYS = 64;
    static final int ATTEMPTS_PER_KEY = 80;
    static final long FAULT_AT_MS = 3_000;
    static final long DRAIN_HOLD_MS = 5_000;
    static final long AFTER_HEAL_MS = 5_000;
    static final Duration DEADLINE = Duration.ofSeconds(2);
    static final Duration READY_WITHIN = Duration.ofMinutes(3);
    static final long THINK_MS = 30;
    static final long PINNED_THINK_MS = 100;

    enum Round { DELETE_LEADER, DELETE_RANDOM_POD, ROLLING_RESTART, DRAIN_LEADER_NODE, DELETE_ALL_PODS }

    /**
     * Unlike the Docker cluster, the Kubernetes cluster and its volumes outlive a test run. Every key and
     * value of a run starts with this, so a run never meets the data of an earlier one: a value read
     * before this run wrote it would look like a read from the future.
     */
    static final String RUN = Long.toString(System.currentTimeMillis(), 36);

    private static KubeCluster cluster;
    private static final List<String> REPORT = new ArrayList<>();
    /** The final value of every key of the rounds so far; {@code null}: absent. */
    private static final Map<String, String> EARLIER = new LinkedHashMap<>();

    @TempDir
    static Path workDir;

    @BeforeAll
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    static void connect() {
        cluster = new KubeCluster(List.of("raftkv-0", "raftkv-1", "raftkv-2"));
        cluster.start();
        cluster.awaitAllReady(READY_WITHIN);
        awaitLeader(Duration.ofSeconds(60));
        // The cluster and its disks outlive a test run: the first round must snapshot past where the
        // previous run left the logs, not past 0.
        highestBase = cluster.logs(workDir).values().stream().mapToLong(NodeLog::baseIndex).max().orElse(0);
    }

    @AfterAll
    static void disconnect() {
        if (cluster != null) {
            cluster.close();
        }
        System.out.println("KubernetesIT measurements:\n  " + String.join("\n  ", REPORT));
    }

    /** A round takes up to a few minutes (a rollout, a drain), longer than the default limit of 60 s. */
    @ParameterizedTest(name = "{0}")
    @Timeout(value = 15, unit = TimeUnit.MINUTES)
    @EnumSource(Round.class)
    void historyStaysLinearizableUnderKubernetesFault(Round round) throws Exception {
        String name = RUN + "-" + round;
        History history = ChaosClient.monotonicHistory();
        Workload workload = new Workload(name, KEYS, ATTEMPTS_PER_KEY, THINK_MS, PINNED_THINK_MS);
        AtomicBoolean stop = new AtomicBoolean();
        ExecutorService pool = Executors.newFixedThreadPool(CLIENTS + 3);
        String cordoned = null;
        String hit;
        long faultStart;
        long faultEnd;
        long healed;
        try {
            List<Future<?>> clients = new ArrayList<>();
            for (int i = 0; i < CLIENTS; i++) {
                ChaosClient client = new ChaosClient(name + "-c" + i, cluster.channels(), history, DEADLINE, 5,
                        Duration.ofMillis(100), ChaosChecks::pause);
                Random random = new Random(i);
                clients.add(pool.submit(() -> workload.work(client, random, stop)));
            }
            for (String id : cluster.ids()) {
                ChaosClient pinned = ChaosClient.pinned(name + "-pinned-" + id, id, cluster.channels().get(id),
                        history, DEADLINE, ChaosChecks::pause);
                Random random = new Random(id.hashCode());
                clients.add(pool.submit(() -> workload.readPinned(pinned, random, stop)));
            }

            ChaosChecks.pause(FAULT_AT_MS);
            String leaderBefore = awaitLeader(Duration.ofSeconds(10));
            Map<String, Pod> before = cluster.pods();
            List<String> victims;
            faultStart = history.now();
            switch (round) {
                case DELETE_LEADER -> {
                    victims = List.of(leaderBefore);
                    cluster.deletePod(leaderBefore);
                }
                case DELETE_RANDOM_POD -> {
                    String victim = cluster.ids().get(new Random(round.name().hashCode()).nextInt(cluster.ids().size()));
                    victims = List.of(victim);
                    cluster.deletePod(victim);
                }
                case ROLLING_RESTART -> {
                    victims = cluster.ids();
                    cluster.rollingRestart();
                }
                case DRAIN_LEADER_NODE -> {
                    victims = List.of(leaderBefore);
                    cordoned = before.get(leaderBefore).node();
                    cluster.drain(cordoned);
                }
                case DELETE_ALL_PODS -> {
                    victims = cluster.ids();
                    cluster.deleteAllPods();
                }
                default -> throw new IllegalStateException(round.name());
            }
            faultEnd = history.now(); // the fault took effect somewhere between the two
            hit = String.join(", ", victims) + "; leader before " + leaderBefore;

            // The fault must have taken effect: a leader that was deleted or drained is replaced.
            if (victims.size() == 1 && victims.getFirst().equals(leaderBefore)) {
                String leaderAfter = awaitLeader(Duration.ofSeconds(30));
                hit += ", after " + leaderAfter;
                assertNotEquals(leaderBefore, leaderAfter,
                        () -> round + ": the deleted leader " + leaderBefore + " still leads\n" + cluster.tailOfLogs(20));
            }
            if (round == Round.DRAIN_LEADER_NODE) {
                Pod evicted = cluster.pods().get(leaderBefore);
                assertTrue(evicted == null || !evicted.ready() && !"Running".equals(evicted.phase()),
                        () -> round + ": " + leaderBefore + " still runs on the drained node: " + evicted);
                ChaosChecks.pause(DRAIN_HOLD_MS);
                cluster.uncordon(cordoned);
                cordoned = null;
            }
            Map<String, Pod> after = cluster.awaitAllReady(READY_WITHIN);
            healed = history.now();
            for (String v : victims) {
                assertNotEquals(before.get(v).uid(), after.get(v).uid(), () -> round + ": pod " + v + " was not replaced");
            }
            if (round == Round.DRAIN_LEADER_NODE) {
                assertEquals(before.get(leaderBefore).node(), after.get(leaderBefore).node(),
                        () -> round + ": the pod moved off the node that holds its volume");
            }
            ChaosChecks.pause(AFTER_HEAL_MS);
            stop.set(true);
            for (Future<?> client : clients) {
                client.get(2, TimeUnit.MINUTES);
            }
        } finally {
            stop.set(true);
            pool.shutdownNow();
            if (cordoned != null) {
                cluster.uncordon(cordoned); // the round failed half-way: leave the cluster whole
            }
        }

        // Final read of every key, through whichever pod leads.
        awaitLeader(Duration.ofSeconds(30));
        ChaosClient reader = new ChaosClient(name + "-final", cluster.channels(), history, DEADLINE, 50,
                Duration.ofMillis(200), ChaosChecks::pause);
        Map<String, String> finalValues = new HashMap<>();
        for (int k = 0; k < KEYS; k++) {
            ChaosClient.Result read = reader.get(workload.key(k));
            assertEquals(Outcome.OK, read.outcome(), () -> "final read failed; " + cluster.tailOfLogs(30));
            finalValues.put(workload.key(k), read.value());
        }

        List<Operation> ops = history.operations();
        Result result = LinearizabilityChecker.check(ops);
        assertTrue(result.linearizable(), () -> round + ": " + result);
        ChaosChecks.assertAcknowledgedWritesReadable(ops, finalValues);
        List<Long> acks = ChaosChecks.writeAcks(ops);
        assertTrue(acks.size() >= 20, () -> round + ": vacuous history, only " + acks.size() + " acknowledged writes");
        long h = healed;
        assertTrue(acks.stream().anyMatch(t -> t > h),
                () -> round + ": no write acknowledged after the cluster was whole again; the clients ran out of work");
        assertSnapshotTaken(round, assertLogsAgree(round));

        if (round == Round.DELETE_ALL_PODS) {
            assertEarlierRoundsSurvived(reader);
        }
        EARLIER.putAll(finalValues);
        REPORT.add(round + " (hit " + hit + "): " + measure(acks, faultStart, faultEnd, healed));
    }

    /** After every pod was deleted at once, each key of the earlier rounds reads as it did at their end. */
    private static void assertEarlierRoundsSurvived(ChaosClient reader) {
        assertTrue(EARLIER.size() >= KEYS, () -> "the earlier rounds did not run: only " + EARLIER.size() + " keys");
        for (Map.Entry<String, String> e : EARLIER.entrySet()) {
            ChaosClient.Result read = reader.get(e.getKey());
            assertEquals(Outcome.OK, read.outcome(), () -> "read of " + e.getKey() + " failed");
            if (!Objects.equals(e.getValue(), read.value())) {
                fail("after all pods were deleted, " + e.getKey() + " reads " + read.value() + ", but it was "
                        + e.getValue() + " at the end of its round");
            }
        }
    }

    /**
     * Once the cluster is quiet, the leader brings every log to the same entries (each pod compacted
     * up to its own snapshot). Returns the logs.
     */
    private static Map<String, NodeLog> assertLogsAgree(Round round) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            Map<String, NodeLog> logs = cluster.logs(workDir);
            Optional<String> difference = ChaosChecks.logsDisagree(logs);
            if (difference.isEmpty()) {
                return logs;
            }
            if (System.nanoTime() > deadline) {
                fail(round + ": logs still differ after 20 s of quiet: " + difference.get());
            }
            ChaosChecks.pause(500);
        }
    }

    /**
     * Every round must take snapshots: some pod's log base moved past where it was before the round.
     * Needs a small {@code RAFTKV_SNAPSHOT_THRESHOLD} ({@code SNAPSHOT_THRESHOLD=50 deploy/kind/up.sh}).
     */
    private static void assertSnapshotTaken(Round round, Map<String, NodeLog> logs) {
        long highest = logs.values().stream().mapToLong(NodeLog::baseIndex).max().orElse(0);
        assertTrue(highest > highestBase, round + ": no snapshot this round (highest log base " + highest
                + ", before the round " + highestBase + "); was the cluster deployed with SNAPSHOT_THRESHOLD=50?");
        highestBase = highest;
        REPORT.add(round + ": log bases " + logs.values().stream().map(l -> Long.toString(l.baseIndex())).toList());
    }

    /**
     * As in {@code DockerChaosIT}: the stretch without an acknowledged write that covers the fault, from
     * the last write acknowledged before the {@code kubectl} call to the first one after it returned
     * (for a rolling restart the call returns only when the rollout is done, so this is the whole
     * rollout); the longest stretch of the round; and the time from the call until all pods were ready.
     */
    private static String measure(List<Long> acks, long faultStart, long faultEnd, long healed) {
        long lastBefore = acks.stream().filter(t -> t < faultStart).reduce((x, y) -> y).orElse(faultStart);
        Optional<Long> firstAfter = acks.stream().filter(t -> t > faultEnd).findFirst();
        return "no acknowledged write for " + firstAfter.map(t -> (t - lastBefore) + " ms").orElse("the rest of the round")
                + " across the fault (the kubectl call took " + (faultEnd - faultStart) + " ms); longest stretch "
                + ChaosChecks.longestGap(acks) + " ms; all pods ready " + (healed - faultStart)
                + " ms after the fault began; acknowledged writes " + acks.size();
    }

    private static String awaitLeader(Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        while (System.nanoTime() < deadline) {
            Optional<String> leader = cluster.leader();
            if (leader.isPresent()) {
                return leader.get();
            }
            ChaosChecks.pause(200);
        }
        throw new AssertionError("no leader after " + max + "\n" + cluster.tailOfLogs(30));
    }
}
