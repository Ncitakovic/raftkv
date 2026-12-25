package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.History.Call;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker.Result;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import io.github.ncitakovic.raftkv.raft.SimulatedCluster.Network;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Log replication in a 3-node cluster in one JVM ({@link SimulatedCluster}), 50 seeds per scenario.
 * After every single step of every run the cluster checks Election Safety, Log Matching, that
 * committed entries never change, State Machine Safety, Leader Completeness, and that every write
 * acknowledged to a client is the committed entry at its index. The assertions here check what each
 * scenario is about on top of that.
 */
class ClusterReplicationTest {

    private static final List<String> IDS = List.of("a", "b", "c");
    private static final long LIMIT_MS = 5_000;

    @TempDir
    Path dir;

    private final List<SimulatedCluster> clusters = new ArrayList<>();

    @AfterEach
    void closeClusters() {
        clusters.forEach(SimulatedCluster::close);
    }

    /** Every scenario on a calm and on a hostile network (long delays, reordering, duplicates), 50 seeds each. */
    static Stream<Arguments> runs() {
        return Stream.of(Network.CALM, Network.HOSTILE)
                .flatMap(network -> LongStream.rangeClosed(1, 50).mapToObj(seed -> Arguments.of(network, seed)));
    }

    private SimulatedCluster cluster(Network network, long seed) {
        SimulatedCluster cluster = new SimulatedCluster(dir, IDS, seed);
        cluster.network(network);
        clusters.add(cluster);
        return cluster;
    }

    private static List<String> others(String id) {
        return IDS.stream().filter(other -> !other.equals(id)).toList();
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void acknowledgedWritesReachEveryNodeInTheSameOrder(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();

        for (int i = 1; i <= 20; i++) {
            cluster.write(IDS, put("k" + (i % 5), "v" + i), LIMIT_MS);
        }
        cluster.run(500); // heartbeats carry the final commit index to the followers

        String leader = cluster.awaitStableLeader(LIMIT_MS);
        long commitIndex = cluster.node(leader).commitIndex();
        assertEquals(20, cluster.acknowledged().size());
        for (String id : IDS) {
            assertEquals(commitIndex, cluster.node(id).lastApplied(), id);
            for (int k = 0; k < 5; k++) {
                // The last write to k (k = i % 5) was v(15 + k), or v20 for k = 0.
                String expected = "v" + (k == 0 ? 20 : 15 + k);
                assertArrayEquals(bytes(expected), cluster.stateMachine(id).get("k" + k).orElseThrow(), id);
            }
        }
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void leaderThatStepsDownAfterAMajorityHasTheWriteLeavesItToTheNextLeader(Network network, long seed) {
        // DESIGN §4.5: the client must hear "outcome unknown", and the write must survive.
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("warm", "up"), LIMIT_MS);
        String old = cluster.awaitStableLeader(LIMIT_MS);

        CompletableFuture<Applied> write = cluster.propose(old, put("x", "1"));
        cluster.runPending();
        long index = cluster.log(old).lastIndex();
        // As soon as one follower stores it, the entry is on a majority. Cut the old leader off before
        // the acknowledgement gets back to it, so it can neither commit the entry nor answer the client.
        cluster.runUntil("a follower stores the write",
                () -> others(old).stream().anyMatch(id -> cluster.log(id).lastIndex() >= index), LIMIT_MS);
        cluster.isolate(old);
        assertFalse(write.isDone());

        String next = cluster.awaitStableLeader(others(old), LIMIT_MS);
        cluster.healAll();
        cluster.runUntil("the old leader steps down", write::isDone, LIMIT_MS);

        CompletionException failure = assertThrows(CompletionException.class, write::join);
        assertInstanceOf(OutcomeUnknownException.class, failure.getCause());
        // The next leader had the entry (only a node holding it could win) and committed it.
        cluster.runUntil("the next leader commits it", () -> cluster.node(next).commitIndex() >= index, LIMIT_MS);
        assertEquals(put("x", "1"), cluster.log(next).entry(index).command());
        assertEquals(put("x", "1"), cluster.committed().get(index).command());
        cluster.run(500);
        for (String id : IDS) {
            assertArrayEquals(bytes("1"), cluster.stateMachine(id).get("x").orElseThrow(), id);
        }
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void cutOffLeaderWithADivergentSuffixIsRepairedWhenItRejoins(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("a", "1"), LIMIT_MS);
        String old = cluster.awaitStableLeader(LIMIT_MS);

        // The old leader is cut off and appends writes that nobody else will ever get.
        cluster.isolate(old);
        long before = cluster.log(old).lastIndex();
        List<CompletableFuture<Applied>> lost = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            lost.add(cluster.propose(old, put("lost" + i, "x")));
        }
        cluster.runPending();
        assertEquals(before + 3, cluster.log(old).lastIndex());

        // Meanwhile the other two elect a new leader and commit writes at the same indexes, and one more:
        // the new leader's log ends up longer than the old leader's divergent suffix (Raft paper, Figure 7).
        cluster.awaitStableLeader(others(old), LIMIT_MS);
        cluster.write(others(old), put("b", "2"), LIMIT_MS);
        cluster.write(others(old), put("c", "3"), LIMIT_MS);
        cluster.write(others(old), put("d", "4"), LIMIT_MS);

        cluster.healAll();
        cluster.runUntil("all logs and state machines agree", () -> allAgree(cluster), LIMIT_MS);

        for (CompletableFuture<Applied> write : lost) {
            assertInstanceOf(OutcomeUnknownException.class,
                    assertThrows(CompletionException.class, write::join).getCause());
        }
        for (String id : IDS) {
            for (int i = 0; i < 3; i++) {
                assertTrue(cluster.stateMachine(id).get("lost" + i).isEmpty(), id);
            }
            assertArrayEquals(bytes("3"), cluster.stateMachine(id).get("c").orElseThrow(), id);
        }
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void leaderInAMinorityCannotCommit(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("a", "1"), LIMIT_MS);
        String old = cluster.awaitStableLeader(LIMIT_MS);
        cluster.isolate(old);
        long commitBefore = cluster.node(old).commitIndex();

        CompletableFuture<Applied> write = cluster.propose(old, put("b", "2"));
        cluster.run(2_000);

        // Check-quorum: no majority answers it, so it steps down; the write it already logged may or
        // may not survive elsewhere (here it cannot), so the client is told the outcome is unknown.
        assertTrue(cluster.status(old).role() != Role.LEADER, "it noticed it was cut off");
        assertEquals(commitBefore, cluster.node(old).commitIndex());
        assertTrue(write.isCompletedExceptionally());
        assertInstanceOf(OutcomeUnknownException.class, write.exceptionNow());
        assertTrue(cluster.stateMachine(old).get("b").isEmpty());
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void crashedFollowerCatchesUpAndRebuildsItsStateAfterARestart(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        String leader = cluster.awaitStableLeader(LIMIT_MS);
        String follower = others(leader).getFirst();
        cluster.crash(follower);

        for (int i = 0; i < 10; i++) {
            cluster.write(cluster.runningIds(), put("k" + i, "v" + i), LIMIT_MS);
        }
        cluster.start(follower);
        cluster.runUntil("the restarted follower has applied everything",
                () -> allAgree(cluster) && cluster.node(follower).lastApplied() >= 11, LIMIT_MS);

        for (int i = 0; i < 10; i++) {
            assertArrayEquals(bytes("v" + i), cluster.stateMachine(follower).get("k" + i).orElseThrow());
        }
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void leaderThatCrashesWithUncommittedWritesLosesOnlyThose(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("a", "1"), LIMIT_MS);
        String old = cluster.awaitStableLeader(LIMIT_MS);

        cluster.isolate(old);
        List<CompletableFuture<Applied>> lost = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            lost.add(cluster.propose(old, put("lost" + i, "x")));
        }
        cluster.runPending();
        cluster.run(20); // requests in flight while it is cut off are lost: the writes exist only on old
        cluster.crash(old);
        cluster.healAll();
        lost.forEach(w -> assertInstanceOf(OutcomeUnknownException.class,
                assertThrows(CompletionException.class, w::join).getCause()));

        cluster.write(others(old), put("b", "2"), LIMIT_MS);
        cluster.start(old); // its log still ends with the three writes, on disk
        cluster.runUntil("all logs and state machines agree", () -> allAgree(cluster), LIMIT_MS);

        for (String id : IDS) {
            assertArrayEquals(bytes("1"), cluster.stateMachine(id).get("a").orElseThrow(), id);
            assertArrayEquals(bytes("2"), cluster.stateMachine(id).get("b").orElseThrow(), id);
            if (network == Network.CALM) {
                assertTrue(cluster.stateMachine(id).get("lost0").isEmpty(), id);
            }
            // On a hostile network a request sent while old was cut off can arrive after the heal, so
            // a "lost" write may reach a follower and be committed: allowed, since its client got
            // "outcome unknown". allAgree above already shows every node then has it.
        }
    }

    /**
     * Raft paper, Figure 8, on 3 nodes. A leader may count replicas only for entries of its own term.
     * Here the old leader s1 comes back in a later term and copies its old-term entries to s2: they
     * are then on a majority, but must not be committed. If s1 committed them by counting, s3 (whose
     * last entry has a newer term) could still win the next election and overwrite them.
     */
    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void entriesOfAnEarlierTermAreNotCommittedByCountingReplicas(Network network, long seed) {
        // Steps 1-3 force an exact order of events, so they run on a calm network; step 4, where s3
        // must overwrite the old-term entries, runs on the network under test.
        SimulatedCluster cluster = cluster(Network.CALM, seed);
        cluster.startAll();
        String s1 = cluster.awaitStableLeader(LIMIT_MS);
        long t = cluster.status(s1).term();
        cluster.runUntil("everyone has the first NOOP", () -> IDS.stream().allMatch(id -> cluster.log(id).lastIndex() == 1),
                LIMIT_MS);

        // 1. s1 appends 70 entries of term t that nobody else receives, then crashes.
        cluster.isolate(s1);
        for (int i = 0; i < 70; i++) {
            cluster.propose(s1, put("old" + i, "x"));
        }
        cluster.runPending();
        cluster.run(20); // while it is cut off: its requests in flight are lost, not delivered after the heal
        cluster.crash(s1);
        cluster.healAll();

        // 2. One of the others wins the next term and crashes before its NOOP reaches anyone.
        List<String> rest = others(s1);
        cluster.runUntil("a leader among " + rest,
                () -> rest.stream().anyMatch(id -> cluster.status(id).role() == Role.LEADER), LIMIT_MS);
        String s3 = rest.stream().filter(id -> cluster.status(id).role() == Role.LEADER).findFirst().orElseThrow();
        String s2 = rest.stream().filter(id -> !id.equals(s3)).findFirst().orElseThrow();
        cluster.isolate(s3);
        cluster.crash(s3);
        cluster.run(20); // its NOOP, in flight, is lost
        assertEquals(1, cluster.log(s2).lastIndex(), "s3's NOOP never reached s2");

        // 3. s1 restarts and leads a later term with s2's vote (s3 is still down and cut off). Its
        //    first batch to s2 holds only entries of term t; once s2 stores it, block s1's requests
        //    to s2 but let s2's acknowledgement through, then crash s1.
        cluster.start(s1);
        cluster.runUntil("s2 stores s1's first batch",
                () -> cluster.log(s2).lastIndex() >= 1 + RaftNode.MAX_ENTRIES_PER_REQUEST, LIMIT_MS);
        assertEquals(t, cluster.log(s2).termAt(cluster.log(s2).lastIndex()), "the batch is all term t");
        cluster.blockRequests(s1, s2);
        cluster.run(30);
        cluster.crash(s1);

        // 4. s3 returns. Its last entry (its NOOP, term > t) beats s2's, so it wins and overwrites
        //    s2's term-t entries; that is safe only because none of them was committed.
        cluster.network(network);
        cluster.run(20); // s1's blocked requests in flight are lost before the links are healed
        cluster.healAll();
        cluster.start(s3);
        cluster.runUntil("s3 leads and has repaired s2",
                () -> cluster.status(s3).role() == Role.LEADER
                        && cluster.log(s2).lastIndex() >= 2
                        && cluster.log(s2).termAt(2) == cluster.log(s3).termAt(2),
                LIMIT_MS);
        assertEquals(Command.noop(), cluster.log(s2).entry(2).command());
        // (Had s1 committed its term-t entries in step 3, the cluster invariants would already have failed in
        // step 4: s3 leads without them.)
        assertTrue(cluster.committed().values().stream().noneMatch(ClusterReplicationTest::isOld),
                "an old-term entry was committed by counting replicas");
    }

    /**
     * The Figure 8 scenario above, with a client history, for the double mutation of DESIGN 5.3 (no
     * current-term rule <i>and</i> reads before the leader's NOOP commits). Two differences: s1 has 250
     * old entries instead of 70, so several batches of old entries reach s2 before s1's NOOP does
     * (a read's confirmation round carries the next batch), and s2 restarts in step 4, which clears
     * its volatile commit index.
     *
     * <p>A client history is recorded too and must be linearizable: the old writes (open: s1 crashed
     * before answering), reads of {@code old5} on s1 while it leads with the old-term entries on a
     * majority, and a final read after s3 took over. With correct code the reads on s1 are refused
     * (its NOOP is not committed); the checker then has nothing to reject. It rejects the history only
     * if s1 both counted old-term replicas and served reads before its NOOP committed (DESIGN 5.3).
     */
    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void figure8WithAClientHistory(Network network, long seed) {
        // Steps 1-3 force an exact order of events, so they run on a calm network; step 4, where s3
        // must overwrite the old-term entries, runs on the network under test.
        SimulatedCluster cluster = cluster(Network.CALM, seed);
        cluster.startAll();
        String s1 = cluster.awaitStableLeader(LIMIT_MS);
        long t = cluster.status(s1).term();
        cluster.runUntil("everyone has the first NOOP", () -> IDS.stream().allMatch(id -> cluster.log(id).lastIndex() == 1),
                LIMIT_MS);

        // 1. s1 appends 250 entries of term t that nobody else receives, then crashes. Their clients
        //    get "outcome unknown". (250: s1 needs several batches before its NOOP reaches s2, see step 3.)
        History history = new History(cluster::now);
        cluster.isolate(s1);
        for (int i = 0; i < OLD_ENTRIES; i++) {
            Call call = history.invokeWrite("writer", "old" + i, "x" + i);
            cluster.propose(s1, put("old" + i, "x" + i)).whenComplete((applied, error) -> {
                if (error == null) {
                    history.ok(call);
                } else {
                    history.unknown(call);
                }
            });
        }
        cluster.runPending();
        cluster.run(20); // while it is cut off: its requests in flight are lost, not delivered after the heal
        cluster.crash(s1);
        cluster.healAll();

        // 2. One of the others wins the next term and crashes before its NOOP reaches anyone.
        List<String> rest = others(s1);
        cluster.runUntil("a leader among " + rest,
                () -> rest.stream().anyMatch(id -> cluster.status(id).role() == Role.LEADER), LIMIT_MS);
        String s3 = rest.stream().filter(id -> cluster.status(id).role() == Role.LEADER).findFirst().orElseThrow();
        String s2 = rest.stream().filter(id -> !id.equals(s3)).findFirst().orElseThrow();
        cluster.isolate(s3);
        cluster.crash(s3);
        cluster.run(20); // its NOOP, in flight, is lost
        assertEquals(1, cluster.log(s2).lastIndex(), "s3's NOOP never reached s2");

        // 3. s1 restarts and leads a later term with s2's vote (s3 is still down and cut off). Its
        //    first batch to s2 holds only entries of term t; once s2 stores it, block s1's requests
        //    to s2 but let s2's acknowledgement through, then crash s1.
        cluster.start(s1);
        cluster.runUntil("s2 stores s1's first batch",
                () -> cluster.log(s2).lastIndex() >= 1 + RaftNode.MAX_ENTRIES_PER_REQUEST, LIMIT_MS);
        assertEquals(t, cluster.log(s2).termAt(cluster.log(s2).lastIndex()), "the batch is all term t");
        //    Meanwhile a client reads old5 on s1, again and again, until s2 holds three batches (all of
        //    term t: s1's NOOP is the last entry of its log and has not been sent yet).
        CompletableFuture<Optional<byte[]>> read = null;
        Call readCall = null;
        while (cluster.log(s2).lastIndex() < 1 + 3L * RaftNode.MAX_ENTRIES_PER_REQUEST) {
            if (read == null) {
                readCall = history.invokeRead("reader", "old5");
                read = cluster.store(s1).read("old5");
            }
            cluster.run(1);
            if (read.isDone()) {
                record(history, readCall, read);
                read = null;
            }
        }
        cluster.blockRequests(s1, s2);
        cluster.run(30);
        cluster.crash(s1);

        // 4. s3 returns. Its last entry (its NOOP, term > t) beats s2's, so it wins and overwrites
        //    s2's term-t entries; that is safe only because none of them was committed.
        cluster.network(network);
        cluster.run(20); // s1's blocked requests in flight are lost before the links are healed
        cluster.healAll();
        // s2 restarts too: its commit index is volatile, so afterwards it lets a leader overwrite its
        // entries even if s1 had (wrongly) told it they were committed. (Without the restart, s2 would
        // refuse that and stop: a third protection, which does not survive a restart.)
        cluster.crash(s2);
        cluster.start(s2);
        cluster.start(s3);
        cluster.runUntil("s3 leads and has repaired s2",
                () -> cluster.status(s3).role() == Role.LEADER
                        && cluster.log(s2).lastIndex() >= 2
                        && cluster.log(s2).termAt(2) == cluster.log(s3).termAt(2),
                LIMIT_MS);
        assertEquals(Command.noop(), cluster.log(s2).entry(2).command());

        // A final read of old5 through the leader, then the client history must be linearizable.
        while (true) {
            Call call = history.invokeRead("final", "old5");
            CompletableFuture<Optional<byte[]>> result = cluster.store(cluster.awaitStableLeader(LIMIT_MS)).read("old5");
            cluster.runUntil("final read", result::isDone, LIMIT_MS);
            if (record(history, call, result)) {
                break;
            }
        }
        Result result = LinearizabilityChecker.check(history);
        assertTrue(result.linearizable(), () -> "seed " + seed + ": " + result);
        // (Had s1 committed its term-t entries in step 3, the cluster invariants would already have failed in
        // step 4: s3 leads without them.)
        assertTrue(cluster.committed().values().stream().noneMatch(ClusterReplicationTest::isOld),
                "an old-term entry was committed by counting replicas");
    }

    // ---- helpers ----

    private static final int OLD_ENTRIES = 250;

    /**
     * Records a finished read; true if it succeeded. Only a follower's refusal counts as failed; any
     * other error (e.g. not ready) leaves it open. Either way a read that returned nothing constrains nothing.
     */
    private static boolean record(History history, Call call, CompletableFuture<Optional<byte[]>> read) {
        try {
            history.read(call, read.join().map(v -> new String(v, StandardCharsets.UTF_8)).orElse(null));
            return true;
        } catch (CompletionException e) {
            if (e.getCause() instanceof NotLeaderException) {
                history.fail(call);
            } else {
                history.unknown(call);
            }
            return false;
        }
    }

    private static boolean isOld(LogEntry entry) {
        return entry.command().key().startsWith("old");
    }

    /** Every running node has the same log and has applied all of it. */
    private static boolean allAgree(SimulatedCluster cluster) {
        List<String> running = cluster.runningIds();
        String first = running.getFirst();
        long last = cluster.log(first).lastIndex();
        for (String id : running) {
            if (cluster.log(id).lastIndex() != last || cluster.node(id).lastApplied() != last) {
                return false;
            }
            if (!cluster.log(id).entriesFrom(1, Integer.MAX_VALUE).equals(cluster.log(first).entriesFrom(1, Integer.MAX_VALUE))) {
                return false;
            }
        }
        return true;
    }

    // ---- reads (ReadIndex) ----

    /** Old answers held back, and how often one arrives: together longer than {@link #LIMIT_MS}. */
    private static final int SLOW_ANSWERS = 60;
    private static final long SLOW_ANSWER_EVERY_MS = 100;

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void readOnTheNextLeaderSeesWritesAcknowledgedByThePreviousOne(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("x", "1"), LIMIT_MS);
        cluster.write(IDS, put("x", "2"), LIMIT_MS);
        String oldLeader = cluster.awaitStableLeader(LIMIT_MS);

        cluster.crash(oldLeader);
        List<String> survivors = others(oldLeader);
        String newLeader = cluster.awaitStableLeader(survivors, LIMIT_MS);

        // Right after the election the new leader may answer "not ready" until its NOOP commits; a
        // client retries. Whatever answer it gives must hold x = 2.
        CompletableFuture<Optional<byte[]>> read = cluster.read(newLeader, "x");
        cluster.runUntil("read on " + newLeader + " done", read::isDone, LIMIT_MS);
        while (read.isCompletedExceptionally()) {
            Throwable cause = assertThrows(CompletionException.class, read::join).getCause();
            assertInstanceOf(LeaderNotReadyException.class, cause);
            cluster.run(1);
            read = cluster.read(newLeader, "x");
            CompletableFuture<Optional<byte[]>> retry = read;
            cluster.runUntil("read on " + newLeader + " done", retry::isDone, LIMIT_MS);
        }
        assertArrayEquals(bytes("2"), read.join().orElseThrow());
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void deposedLeaderNeverAnswersAReadFromItsStaleState(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("x", "1"), LIMIT_MS);
        String oldLeader = cluster.awaitStableLeader(LIMIT_MS);

        cluster.isolate(oldLeader);
        List<String> majority = others(oldLeader);
        cluster.write(majority, put("x", "2"), LIMIT_MS); // a new leader on the other side has x = 2

        // The cut-off node may still believe it leads; its state machine still holds x = 1.
        CompletableFuture<Optional<byte[]>> staleRead = cluster.read(oldLeader, "x");
        cluster.run(1_000);
        assertFalse(staleRead.isDone() && !staleRead.isCompletedExceptionally(),
                "a deposed leader answered a read without a majority");

        cluster.run(20); // let messages sent before the heal land first
        cluster.healAll();
        cluster.runUntil("stale read failed", staleRead::isDone, LIMIT_MS);
        Throwable cause = assertThrows(CompletionException.class, staleRead::join).getCause();
        assertInstanceOf(NotLeaderException.class, cause);
    }

    /**
     * A response from the leader's own term that arrives late must not confirm a read that came after
     * the request was sent: by then a newer leader may have committed a write. Here the leader's
     * requests are blocked (so the others elect a new leader and write x = 2), while heartbeat answers
     * from one follower, sent while it still followed the old leader, arrive very late: one every 100 ms,
     * which keeps the old leader's check-quorum satisfied, and the rest only after the read arrives.
     */
    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void lateAnswerFromBeforeTheReadDoesNotConfirmIt(Network network, long seed) {
        SimulatedCluster cluster = cluster(network, seed);
        cluster.startAll();
        cluster.write(IDS, put("x", "1"), LIMIT_MS);
        String oldLeader = cluster.awaitStableLeader(LIMIT_MS);
        List<String> rest = others(oldLeader);
        String slow = rest.get(0);

        cluster.holdResponses(slow, oldLeader);
        cluster.runUntil("heartbeat answers from " + slow + " are held",
                () -> cluster.heldResponseCount() >= SLOW_ANSWERS, LIMIT_MS);
        // No new requests between the old leader and the others, either way; responses still flow.
        for (String other : rest) {
            cluster.blockRequests(oldLeader, other);
            cluster.blockRequests(other, oldLeader);
        }
        cluster.trickleHeldResponses(SLOW_ANSWER_EVERY_MS);
        cluster.write(rest, put("x", "2"), LIMIT_MS);
        // Without this the read is simply refused, and the run shows nothing about old answers.
        assertEquals(Role.LEADER, cluster.status(oldLeader).role(), "the old leader still believes it leads");
        assertTrue(cluster.heldResponseCount() > 0, "an old answer is still to come");

        CompletableFuture<Optional<byte[]>> staleRead = cluster.read(oldLeader, "x");
        cluster.run(20);
        cluster.releaseHeldResponses(); // the old answer arrives after the read
        cluster.run(1_000);
        assertFalse(staleRead.isDone() && !staleRead.isCompletedExceptionally(),
                "a read was confirmed by an answer to a request sent before it");

        cluster.healAll();
        cluster.runUntil("stale read failed", staleRead::isDone, LIMIT_MS);
        assertInstanceOf(NotLeaderException.class, assertThrows(CompletionException.class, staleRead::join).getCause());
    }

    /**
     * Five nodes, split {L, F} | {the other three}. L still hears from F in its own term, so it keeps
     * getting fresh answers; but they are only 2 of 5. The other three elect a leader and overwrite x.
     * L must not count its old answers from the three towards a majority for a new read. One of the
     * three's old answers arrive very late, one every 100 ms: with F's they keep L's check-quorum
     * satisfied, so L still believes it leads when the read arrives.
     */
    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void leaderWithAMinorityThatStillAnswersCannotServeReads(Network network, long seed) {
        List<String> five = List.of("a", "b", "c", "d", "e");
        SimulatedCluster cluster = new SimulatedCluster(dir, five, seed);
        clusters.add(cluster);
        cluster.network(network);
        cluster.startAll();
        cluster.write(five, put("x", "1"), LIMIT_MS);
        String oldLeader = cluster.awaitStableLeader(LIMIT_MS);
        List<String> followers = five.stream().filter(id -> !id.equals(oldLeader)).toList();
        String loyal = followers.get(0);
        List<String> majority = followers.subList(1, followers.size());
        cluster.holdResponses(majority.getFirst(), oldLeader);
        cluster.runUntil("heartbeat answers from " + majority.getFirst() + " are held",
                () -> cluster.heldResponseCount() >= SLOW_ANSWERS, LIMIT_MS);
        // No new requests between the two sides, either way; responses already on their way still arrive.
        for (String a : List.of(oldLeader, loyal)) {
            for (String b : majority) {
                cluster.blockRequests(a, b);
                cluster.blockRequests(b, a);
            }
        }
        cluster.trickleHeldResponses(SLOW_ANSWER_EVERY_MS);
        cluster.write(majority, put("x", "2"), LIMIT_MS);
        assertEquals(Role.LEADER, cluster.status(oldLeader).role(), "the old leader still believes it leads");

        CompletableFuture<Optional<byte[]>> staleRead = cluster.read(oldLeader, "x");
        cluster.run(1_000); // the old leader keeps exchanging AppendEntries with its loyal follower
        assertFalse(staleRead.isDone() && !staleRead.isCompletedExceptionally(),
                "a leader with 2 of 5 answered a read");

        cluster.releaseHeldResponses();
        cluster.run(20);
        cluster.healAll();
        cluster.runUntil("stale read failed", staleRead::isDone, LIMIT_MS);
        assertInstanceOf(NotLeaderException.class, assertThrows(CompletionException.class, staleRead::join).getCause());
    }

    private static Command put(String key, String value) {
        return Command.put(key, bytes(value));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
