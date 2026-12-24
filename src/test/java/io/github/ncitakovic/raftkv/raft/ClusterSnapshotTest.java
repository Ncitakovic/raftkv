package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.raft.SimulatedCluster.Network;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Snapshots, compaction and InstallSnapshot in the simulated cluster (DESIGN §7), with every
 * invariant of {@link SimulatedCluster} checked after each step, including that a restored state is
 * exactly the committed entries up to its index. Each seed draws its own threshold (5–50 entries) and
 * chunk size (8–256 bytes), so snapshots happen all the time and most are sent in several chunks.
 */
class ClusterSnapshotTest {

    private static final List<String> IDS = List.of("a", "b", "c");
    private static final long LIMIT_MS = 10_000;

    @TempDir
    Path dir;

    private final List<SimulatedCluster> clusters = new ArrayList<>();

    @AfterEach
    void closeClusters() {
        clusters.forEach(SimulatedCluster::close);
    }

    /**
     * Every scenario on a calm and on a hostile network, 15 seeds each (each run writes 100–160
     * entries, with a snapshot and a compaction every few of them, so a run costs about 1.5 s).
     */
    static Stream<Arguments> runs() {
        return Stream.of(Network.CALM, Network.HOSTILE)
                .flatMap(network -> LongStream.rangeClosed(1, 15).mapToObj(seed -> Arguments.of(network, seed)));
    }

    private SimulatedCluster cluster(Network network, long seed) {
        SplittableRandom random = new SplittableRandom(seed * 7919);
        SimulatedCluster cluster = new SimulatedCluster(dir, IDS, seed)
                .withSnapshots(random.nextLong(5, 51), random.nextInt(8, 257));
        cluster.network(network);
        clusters.add(cluster);
        return cluster;
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void aFollowerCutOffAcrossSeveralSnapshotsCatchesUpThroughInstallSnapshot(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        String leader = cluster.awaitStableLeader(LIMIT_MS);
        String follower = others(leader).getFirst();
        cluster.isolate(follower);

        List<String> majority = others(follower);
        for (int i = 0; i < 120; i++) {
            cluster.write(majority, put("k" + (i % 30), "v" + i), LIMIT_MS);
        }
        String current = cluster.awaitStableLeader(majority, LIMIT_MS);
        assertTrue(cluster.log(current).baseIndex() > cluster.log(follower).lastIndex(),
                "the leader no longer has the entries the follower needs");

        cluster.healAll();
        cluster.runUntil("the follower has caught up", () -> allAgree(cluster), LIMIT_MS);

        assertTrue(cluster.node(follower).snapshotIndex() > 0, "it caught up from a snapshot");
        for (int i = 90; i < 120; i++) {
            assertArrayEquals(bytes("v" + i), cluster.stateMachine(follower).get("k" + (i % 30)).orElseThrow());
        }
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void aCrashedFollowerRestartsFromItsSnapshotAndGetsTheLeadersNewerOne(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        for (int i = 0; i < 60; i++) {
            cluster.write(IDS, put("k" + (i % 20), "v" + i), LIMIT_MS);
        }
        String leader = cluster.awaitStableLeader(LIMIT_MS);
        String follower = others(leader).getFirst();
        cluster.runUntil("the follower has a snapshot", () -> cluster.node(follower).snapshotIndex() > 0, LIMIT_MS);
        cluster.crash(follower);
        for (int i = 60; i < 160; i++) {
            cluster.write(cluster.runningIds(), put("k" + (i % 20), "v" + i), LIMIT_MS);
        }

        cluster.start(follower);
        cluster.runUntil("the restarted follower has caught up", () -> allAgree(cluster), LIMIT_MS);

        for (int i = 140; i < 160; i++) {
            assertArrayEquals(bytes("v" + i), cluster.stateMachine(follower).get("k" + (i % 20)).orElseThrow());
        }
    }

    /**
     * A leader cut off with writes it never committed rejoins after the others have moved on and
     * compacted past those entries. It must end with the new leader's state; its uncommitted writes are
     * gone, even though its log held entries at the indexes the snapshot covers.
     */
    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void aDeposedLeaderWithUncommittedEntriesIsOverwrittenBySnapshot(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        for (int i = 0; i < 10; i++) {
            cluster.write(IDS, put("k" + i, "v" + i), LIMIT_MS);
        }
        String old = cluster.awaitStableLeader(LIMIT_MS);
        cluster.isolate(old);
        for (int i = 0; i < 5; i++) {
            cluster.propose(old, put("lost" + i, "x")); // never committed: no majority
        }
        cluster.run(50);

        List<String> majority = others(old);
        for (int i = 0; i < 100; i++) {
            cluster.write(majority, put("new" + (i % 25), "n" + i), LIMIT_MS);
        }
        cluster.healAll();
        cluster.runUntil("the old leader has caught up", () -> allAgree(cluster), LIMIT_MS);

        for (int i = 0; i < 5; i++) {
            assertTrue(cluster.stateMachine(old).get("lost" + i).isEmpty(), "uncommitted write lost" + i + " survived");
        }
        assertArrayEquals(bytes("n99"), cluster.stateMachine(old).get("new24").orElseThrow());
        assertArrayEquals(bytes("v9"), cluster.stateMachine(old).get("k9").orElseThrow());
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void everyAcknowledgedWriteSurvivesAllNodesRestarting(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        for (int i = 0; i < 80; i++) {
            cluster.write(IDS, put("k" + (i % 40), "v" + i), LIMIT_MS);
        }
        for (String id : IDS) {
            cluster.crash(id);
        }
        cluster.startAll();
        String leader = cluster.awaitStableLeader(LIMIT_MS);
        cluster.write(IDS, put("after", "restart"), LIMIT_MS); // commits everything before it too
        cluster.runUntil("all agree", () -> allAgree(cluster), LIMIT_MS);

        for (String id : IDS) {
            for (int i = 40; i < 80; i++) {
                assertArrayEquals(bytes("v" + i), cluster.stateMachine(id).get("k" + (i % 40)).orElseThrow(), id);
            }
        }
        assertTrue(cluster.log(leader).baseIndex() > 0);
    }

    // ---- helpers ----

    /** Every running node has applied the same entries and holds the same state and the same log tail. */
    private static boolean allAgree(SimulatedCluster cluster) {
        List<String> running = cluster.runningIds();
        String first = running.getFirst();
        long applied = cluster.node(first).lastApplied();
        byte[] state = cluster.stateMachine(first).snapshot().encode();
        for (String id : running) {
            RaftNode node = cluster.node(id);
            RaftLog log = cluster.log(id);
            if (node.lastApplied() != applied || log.lastIndex() != applied) {
                return false;
            }
            if (!Arrays.equals(state, cluster.stateMachine(id).snapshot().encode())) {
                return false;
            }
        }
        long base = running.stream().mapToLong(id -> cluster.log(id).baseIndex()).max().orElseThrow();
        for (String id : running) {
            if (!cluster.log(id).entriesFrom(base + 1, Integer.MAX_VALUE)
                    .equals(cluster.log(first).entriesFrom(base + 1, Integer.MAX_VALUE))) {
                return false;
            }
        }
        return true;
    }

    private static List<String> others(String id) {
        return IDS.stream().filter(other -> !other.equals(id)).toList();
    }

    private static Command put(String key, String value) {
        return Command.put(key, bytes(value));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
