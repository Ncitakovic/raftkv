package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.CommandType;
import io.github.ncitakovic.raftkv.api.v1.Entry;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotResponse;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteRequest;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.log.Snapshot;
import io.github.ncitakovic.raftkv.store.KvStateMachine;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Snapshots on one node, driven by a fake clock (DESIGN §7). The snapshot writer is a queue the test
 * runs by hand, so it decides exactly when a snapshot is encoded and saved relative to everything
 * else, including a stop in between.
 */
class RaftNodeSnapshotTest {

    private static final long TIMEOUT = 200;

    @TempDir
    Path dir;

    private PersistentState state;
    private RaftLog raftLog;
    private KvStateMachine stateMachine;
    private FakeScheduler scheduler;
    private InMemoryTransport transport;
    private RecordingStore store;
    private QueuedWriter writer;
    private RaftNode node;
    private final List<String> stops = new ArrayList<>();
    private int chunkBytes = RaftConfig.DEFAULT_SNAPSHOT_CHUNK_BYTES;

    @BeforeEach
    void setUp() throws IOException {
        state = PersistentState.open(dir.resolve("state"));
        raftLog = RaftLog.open(logFile());
        stateMachine = new KvStateMachine();
        scheduler = new FakeScheduler();
        transport = new InMemoryTransport();
        store = new RecordingStore(SnapshotStore.inDirectory(dir.resolve("snapshots")));
        writer = new QueuedWriter();
    }

    @AfterEach
    void closeLog() throws IOException {
        raftLog.close();
    }

    // ---- taking snapshots ----

    @Test
    void aSnapshotIsTakenAtTheThresholdAndThenTheLogIsCompacted() throws Exception {
        startSingleNode(3); // its NOOP is entry 1
        put("a", "1");
        assertEquals(0, writer.pending(), "2 entries applied: below the threshold");
        put("b", "2");
        assertEquals(1, writer.pending());
        assertEquals(0, raftLog.baseIndex(), "nothing is deleted before the snapshot is durable");

        writer.runAll();
        scheduler.runPending();

        assertEquals(3, store.saved.get(0).lastIncludedIndex());
        assertEquals(1, store.saved.get(0).lastIncludedTerm());
        assertEquals(3, raftLog.baseIndex());
        assertEquals(1, raftLog.baseTerm());
        assertEquals(3, node.snapshotIndex());
        put("c", "3");
        assertArrayEquals(bytes("1"), stateMachine.get("a").orElseThrow());
    }

    @Test
    void aSnapshotHoldsTheStateOfTheMomentItWasTaken() throws Exception {
        startSingleNode(3);
        put("a", "1");
        put("b", "2"); // snapshot captured at index 3
        put("a", "changed later");
        put("c", "3");

        writer.runAll();
        scheduler.runPending();

        KvStateMachine restored = new KvStateMachine();
        restored.restore(3, store.saved.get(0).data());
        assertArrayEquals(bytes("1"), restored.get("a").orElseThrow());
        assertTrue(restored.get("c").isEmpty());
    }

    @Test
    void onlyOneSnapshotAtATimeAndTheNextFollowsWhenItIsDone() throws Exception {
        startSingleNode(2);
        put("a", "1"); // index 2: snapshot started
        put("b", "2");
        put("c", "3");
        put("d", "4"); // index 5
        assertEquals(1, writer.pending());

        writer.runAll();
        scheduler.runPending(); // compacts to 2, and 5 - 2 >= 2 starts the next one at once
        assertEquals(2, raftLog.baseIndex());
        assertEquals(1, writer.pending());

        writer.runAll();
        scheduler.runPending();
        assertEquals(List.of(2L, 5L), store.saved.stream().map(Snapshot::lastIncludedIndex).toList());
        assertEquals(5, raftLog.baseIndex());
    }

    @Test
    void noSnapshotsWithoutAThreshold() throws Exception {
        startSingleNode(0);
        for (int i = 0; i < 20; i++) {
            put("k" + i, "v");
        }
        assertEquals(0, writer.pending());
        assertEquals(0, raftLog.baseIndex());
    }

    /** Mutation check (DESIGN §7.3, step 2): a snapshot must cover applied entries only, never the whole log. */
    @Test
    void aFollowerNeverSnapshotsEntriesThatAreNotCommitted() throws Exception {
        startNode(List.of("n2", "n3"), 2);
        // The leader sends 5 entries but has committed only 3 of them.
        AppendEntriesResponse reply = appendFrom("n2", 1, 0, 0, 3,
                put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "3"), put(1, "d", "4"), put(1, "e", "5"));
        assertTrue(reply.getSuccess());
        assertEquals(3, node.lastApplied());

        writer.runAll();
        scheduler.runPending();

        Snapshot snapshot = store.saved.get(0);
        assertEquals(3, snapshot.lastIncludedIndex(), "only up to lastApplied");
        assertEquals(3, raftLog.baseIndex());
        assertEquals(5, raftLog.lastIndex(), "the uncommitted entries stay in the log");
        KvStateMachine restored = new KvStateMachine();
        restored.restore(3, snapshot.data());
        assertTrue(restored.get("d").isEmpty(), "an uncommitted write is not in the snapshot");
    }

    // ---- InstallSnapshot: leader ----

    @Test
    void aLeaderSendsItsSnapshotInChunksToAFollowerBehindItsBase() throws Exception {
        chunkBytes = 4;
        startLeaderWithCompactedLog(); // n3 never answered: its nextIndex is 1, the base is 2
        var first = lastSnapshotTo("n3");
        assertEquals(2, first.request().getLastIncludedIndex());
        assertEquals(1, first.request().getLastIncludedTerm());
        assertEquals(0, first.request().getOffset());
        assertEquals(4, first.request().getData().size());
        assertFalse(first.request().getDone());

        byte[] expected = store.saved.get(0).data();
        java.io.ByteArrayOutputStream got = new java.io.ByteArrayOutputStream();
        got.writeBytes(first.request().getData().toByteArray());
        var sent = first;
        while (!sent.request().getDone()) {
            replySnapshot(sent, false, sent.request().getOffset() + sent.request().getData().size());
            var next = lastSnapshotTo("n3");
            assertEquals(sent.request().getOffset() + sent.request().getData().size(), next.request().getOffset(),
                    "the next chunk goes as soon as the previous one is answered");
            got.writeBytes(next.request().getData().toByteArray());
            sent = next;
        }
        assertArrayEquals(expected, got.toByteArray());

        replySnapshot(sent, true, 0);
        int chunks = countSnapshotsTo("n3");
        scheduler.advance(RaftConfig.defaults().heartbeatInterval().toMillis());

        AppendEntriesRequest after = lastAppendTo("n3");
        assertEquals(2, after.getPrevLogIndex(), "AppendEntries continue after the snapshot");
        assertEquals(1, after.getPrevLogTerm());
        assertEquals(chunks, countSnapshotsTo("n3"), "no more chunks");
    }

    @Test
    void anUnansweredChunkIsSentAgainOnlyAfterTheMaximumElectionTimeout() throws Exception {
        startLeaderWithCompactedLog();
        int chunks = countSnapshotsTo("n3");
        long heartbeat = RaftConfig.defaults().heartbeatInterval().toMillis();

        advanceWhile("n2", heartbeat); // still in flight
        assertEquals(chunks, countSnapshotsTo("n3"));
        advanceWhile("n2", RaftConfig.defaults().electionTimeoutMax().toMillis());
        assertEquals(chunks + 1, countSnapshotsTo("n3"));
        assertEquals(0, lastSnapshotTo("n3").request().getOffset());
    }

    @Test
    void aFailedChunkIsSentAgainOnTheNextHeartbeatFromWhereTheFollowerIs() throws Exception {
        chunkBytes = 4;
        startLeaderWithCompactedLog();
        var first = lastSnapshotTo("n3");
        replySnapshot(first, false, 4);
        var second = lastSnapshotTo("n3");
        second.reply().completeExceptionally(new java.io.IOException("lost"));
        scheduler.runPending();
        int chunks = countSnapshotsTo("n3");

        scheduler.advance(RaftConfig.defaults().heartbeatInterval().toMillis());

        assertEquals(chunks + 1, countSnapshotsTo("n3"));
        assertEquals(4, lastSnapshotTo("n3").request().getOffset());
    }

    @Test
    void anInstalledSnapshotCountsAsReplicationForTheCommitIndex() throws Exception {
        startLeader(2);
        // n2 and n3 both silent: the NOOP (1) and a write (2) are only on the leader.
        CompletableFuture<Applied> write = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();
        assertFalse(write.isDone());
        // n3 accepts entry 1 and 2 later; meanwhile nothing commits.
        replyAppend("n3", true, 2);
        assertTrue(write.isDone(), "a majority (n1, n3) has entry 2");
        writer.runAll();
        scheduler.runPending();
        assertEquals(2, raftLog.baseIndex());

        scheduler.advance(RaftConfig.defaults().heartbeatInterval().toMillis()); // n2's nextIndex is 1: snapshot
        var chunk = lastSnapshotTo("n2");
        assertTrue(chunk.request().getDone());
        replySnapshot(chunk, true, 0);
        CompletableFuture<Applied> after = node.propose(Command.put("b", bytes("2")));
        scheduler.runPending();
        AppendEntriesRequest next = lastAppendTo("n2");
        assertEquals(2, next.getPrevLogIndex(), "n2 continues after the snapshot");
        replyAppend("n2", true, 3);
        assertTrue(after.isDone(), "n2 counts for the majority again");
    }

    @Test
    void aSnapshotResponseWithANewerTermMakesTheLeaderStepDown() throws Exception {
        startLeaderWithCompactedLog();
        var chunk = lastSnapshotTo("n3");
        chunk.reply().complete(InstallSnapshotResponse.newBuilder().setTerm(chunk.request().getTerm() + 1).build());
        scheduler.runPending();
        assertEquals(Role.FOLLOWER, node.status().role());
        assertEquals(chunk.request().getTerm() + 1, state.currentTerm());
    }

    // ---- InstallSnapshot: follower ----

    @Test
    void aFollowerInstallsASnapshotSentInChunksAndStartsItsLogAfterIt() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        byte[] data = snapshotOf("k", "v");
        InstallSnapshotResponse r1 = installFrom("n2", 3, 10, 2, 0, java.util.Arrays.copyOfRange(data, 0, 5), false);
        assertFalse(r1.getInstalled());
        assertEquals(5, r1.getNextOffset());
        assertEquals(0, node.commitIndex(), "nothing changes before the last chunk");

        InstallSnapshotResponse r2 = installFrom("n2", 3, 10, 2, 5, java.util.Arrays.copyOfRange(data, 5, data.length), true);

        assertTrue(r2.getInstalled());
        assertEquals(3, r2.getTerm());
        assertEquals(10, node.commitIndex());
        assertEquals(10, node.lastApplied());
        assertArrayEquals(bytes("v"), stateMachine.get("k").orElseThrow());
        assertEquals(10, raftLog.baseIndex());
        assertEquals(10, raftLog.lastIndex());
        assertEquals(new Snapshot(10, 2, data), store.saved.get(0));
        assertEquals(Optional.of("n2"), node.status().leaderId());
        // The next AppendEntries continues after the snapshot.
        assertTrue(appendFrom("n2", 3, 10, 2, 11, put(3, "x", "1")).getSuccess());
        assertArrayEquals(bytes("1"), stateMachine.get("x").orElseThrow());
    }

    /** Election restriction (§5.4.1) with no entry left in the log: the snapshot's last entry counts. */
    @Test
    void votesAreComparedWithTheSnapshotWhenNoEntryFollowsIt() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        assertTrue(installFrom("n2", 3, 10, 2, 0, snapshotOf("k", "v"), true).getInstalled());

        assertFalse(voteFrom("n3", 4, 9, 2).getVoteGranted(), "shorter log");
        assertFalse(voteFrom("n3", 5, 11, 1).getVoteGranted(), "older last term");
        assertTrue(voteFrom("n3", 6, 10, 2).getVoteGranted(), "equal log");

        scheduler.advance(TIMEOUT);
        var preVote = transport.lastRequestVoteTo("n2").request();
        assertEquals(10, preVote.getLastLogIndex());
        assertEquals(2, preVote.getLastLogTerm());
    }

    @Test
    void aFollowerKeepsItsEntriesAfterTheSnapshotIfItHoldsTheSnapshotsLastEntry() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        appendFrom("n2", 1, 0, 0, 0,
                put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "3"), put(1, "d", "4"), put(1, "e", "5"));
        byte[] state3 = stateAfter(put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "3"));

        assertTrue(installFrom("n2", 1, 3, 1, 0, state3, true).getInstalled());

        assertEquals(3, raftLog.baseIndex());
        assertEquals(5, raftLog.lastIndex(), "entries 4 and 5 match the leader's log up to 3: kept");
        assertEquals(3, node.commitIndex());
    }

    /** Mutation check (DESIGN §7.3, step 3): a conflicting suffix must not survive a snapshot. */
    @Test
    void aFollowerDeletesItsWholeLogIfItsEntryAtTheSnapshotIndexHasAnotherTerm() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        appendFrom("n2", 1, 0, 0, 0,
                put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "stale"), put(1, "d", "stale"));
        byte[] state3 = stateAfter(put(1, "a", "1"), put(1, "b", "2"), put(2, "c", "new"));

        assertTrue(installFrom("n3", 2, 3, 2, 0, state3, true).getInstalled());

        assertEquals(3, raftLog.baseIndex());
        assertEquals(2, raftLog.baseTerm());
        assertEquals(3, raftLog.lastIndex(), "entry 4 came after a conflicting entry 3: deleted");
        assertArrayEquals(bytes("new"), stateMachine.get("c").orElseThrow());
        // The leader of term 2 then sends its own entry 4 with prev (3, term 2), which must match.
        assertTrue(appendFrom("n3", 2, 3, 2, 4, put(2, "d", "fresh")).getSuccess());
        assertArrayEquals(bytes("fresh"), stateMachine.get("d").orElseThrow());
    }

    @Test
    void chunksAtTheWrongOffsetOrOfAnotherSnapshotAreRefusedWithTheExpectedOffset() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        byte[] data = snapshotOf("k", "v");
        installFrom("n2", 1, 10, 1, 0, java.util.Arrays.copyOfRange(data, 0, 4), false);

        InstallSnapshotResponse gap = installFrom("n2", 1, 10, 1, 8, new byte[] {1}, false);
        assertFalse(gap.getInstalled());
        assertEquals(4, gap.getNextOffset());
        InstallSnapshotResponse repeated = installFrom("n2", 1, 10, 1, 0, java.util.Arrays.copyOfRange(data, 0, 4), false);
        assertEquals(4, repeated.getNextOffset(), "a repeated first chunk starts it again, with the same bytes");
        InstallSnapshotResponse other = installFrom("n2", 1, 11, 1, 4, new byte[] {1}, false);
        assertEquals(0, other.getNextOffset(), "a chunk of a snapshot it is not receiving: start from 0");

        assertTrue(installFrom("n2", 1, 10, 1, 4, java.util.Arrays.copyOfRange(data, 4, data.length), true).getInstalled());
        assertArrayEquals(bytes("v"), stateMachine.get("k").orElseThrow());
    }

    @Test
    void aSnapshotFromAStaleLeaderIsRefusedAndChangesNothing() throws Exception {
        state.advanceTerm(5);
        startNode(List.of("n2", "n3"), 0);
        InstallSnapshotResponse reply = installFrom("n2", 4, 10, 2, 0, snapshotOf("k", "v"), true);
        assertFalse(reply.getInstalled());
        assertEquals(5, reply.getTerm());
        assertEquals(0, node.commitIndex());
        assertTrue(store.saved.isEmpty());
        assertTrue(node.status().leaderId().isEmpty());
    }

    @Test
    void malformedSnapshotRequestsAreRefused() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        assertFalse(installFrom("n2", 1, 0, 0, 0, new byte[0], true).getInstalled(), "no index");
        assertFalse(installFrom("n2", 1, 3, 0, 0, new byte[0], true).getInstalled(), "no term");
        assertFalse(installFrom("n2", 1, 3, 2, 0, new byte[0], true).getInstalled(), "term after the leader's");
        assertFalse(installFrom("", 1, 3, 1, 0, new byte[0], true).getInstalled(), "no leader");
        assertTrue(store.saved.isEmpty());
    }

    @Test
    void aSnapshotThatTheFollowersStateAlreadyCoversIsAcknowledgedWithoutChanges() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        appendFrom("n2", 1, 0, 0, 3, put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "3"));
        assertEquals(3, node.commitIndex());

        assertTrue(installFrom("n2", 1, 2, 1, 0, snapshotOf("other", "x"), true).getInstalled());
        assertTrue(store.saved.isEmpty());
        assertEquals(0, raftLog.baseIndex());
        assertTrue(stateMachine.get("other").isEmpty());
    }

    /** Mutation check (DESIGN §7.3, step 3): chunks from the leader keep the follower from starting an election. */
    @Test
    void snapshotChunksResetTheElectionTimer() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        byte[] data = new byte[64];
        for (int i = 0; i < 10; i++) { // 10 × 100 ms, each well inside the 200 ms timeout
            installFrom("n2", 1, 50, 1, i * 4L, java.util.Arrays.copyOfRange(data, i * 4, i * 4 + 4), false);
            scheduler.advance(TIMEOUT / 2);
            assertEquals(Role.FOLLOWER, node.status().role(), "after chunk " + i);
        }
        assertTrue(transport.requestVotes().isEmpty(), "no PreVote was sent");
    }

    @Test
    void aFollowerWritingItsOwnSnapshotAsksForTheChunkAgainLater() throws Exception {
        startNode(List.of("n2", "n3"), 2);
        appendFrom("n2", 1, 0, 0, 2, put(1, "a", "1"), put(1, "b", "2"));
        assertEquals(1, writer.pending(), "its own snapshot at 2 is being written");

        InstallSnapshotResponse busy = installFrom("n2", 1, 10, 1, 0, snapshotOf("k", "v"), true);
        assertFalse(busy.getInstalled());
        assertEquals(0, busy.getNextOffset());

        writer.runAll();
        scheduler.runPending();
        assertTrue(installFrom("n2", 1, 10, 1, 0, snapshotOf("k", "v"), true).getInstalled());
        assertEquals(10, raftLog.baseIndex());
    }

    @Test
    void aNewLeaderMayContinueASnapshotAnotherLeaderStarted() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        byte[] data = snapshotOf("k", "v");
        installFrom("n2", 2, 10, 1, 0, java.util.Arrays.copyOfRange(data, 0, 4), false);

        assertTrue(installFrom("n3", 3, 10, 1, 4, java.util.Arrays.copyOfRange(data, 4, data.length), true).getInstalled());

        assertEquals(3, state.currentTerm());
        assertEquals(new Snapshot(10, 1, data), store.saved.get(0));
        assertArrayEquals(bytes("v"), stateMachine.get("k").orElseThrow());
    }

    @Test
    void aCrashBetweenSavingAnInstalledSnapshotAndCuttingTheLogKeepsTheMatchingSuffix() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        appendFrom("n2", 1, 0, 0, 0,
                put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "3"), put(1, "d", "4"), put(1, "e", "5"));
        crashAfterSavingInstalled("n2", 1, 3, 1, stateAfter(put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "3")));
        assertEquals(0, raftLog.baseIndex(), "the log was not cut before the crash");

        restart(List.of("n2", "n3"), 0);

        assertEquals(3, raftLog.baseIndex());
        assertEquals(5, raftLog.lastIndex(), "entries 4 and 5 were acknowledged to the leader: they must survive");
        assertEquals(3, node.commitIndex());
        assertArrayEquals(bytes("3"), stateMachine.get("c").orElseThrow());
    }

    @Test
    void aCrashBetweenSavingAnInstalledSnapshotAndCuttingTheLogDropsAConflictingLog() throws Exception {
        startNode(List.of("n2", "n3"), 0);
        appendFrom("n2", 1, 0, 0, 0,
                put(1, "a", "1"), put(1, "b", "2"), put(1, "c", "stale"), put(1, "d", "stale"));
        crashAfterSavingInstalled("n3", 2, 3, 2, stateAfter(put(1, "a", "1"), put(1, "b", "2"), put(2, "c", "new")));
        assertEquals(4, raftLog.lastIndex(), "the log was not cut before the crash");

        restart(List.of("n2", "n3"), 0);

        assertEquals(3, raftLog.baseIndex());
        assertEquals(2, raftLog.baseTerm());
        assertEquals(3, raftLog.lastIndex(), "entry 4 came after a conflicting entry 3: deleted");
        assertArrayEquals(bytes("new"), stateMachine.get("c").orElseThrow());
        assertEquals(2, state.currentTerm());
    }

    // ---- restarting from a snapshot ----

    @Test
    void aRestartedNodeRestoresTheSnapshotThenReplaysTheRest() throws Exception {
        startSingleNode(3);
        put("a", "1");
        put("b", "2"); // snapshot at 3
        writer.runAll();
        scheduler.runPending();
        put("c", "3"); // index 4, only in the log
        restart(3);

        assertEquals(3, raftLog.baseIndex());
        assertArrayEquals(bytes("1"), stateMachine.get("a").orElseThrow());
        assertArrayEquals(bytes("2"), stateMachine.get("b").orElseThrow());
        // The new NOOP commits entry 4 too.
        assertArrayEquals(bytes("3"), stateMachine.get("c").orElseThrow());
        assertEquals(5, node.lastApplied());
    }

    @Test
    void aSnapshotSavedJustBeforeAStopIsUsedAndTheLogCompactedOnTheNextStart() throws Exception {
        startSingleNode(3);
        put("a", "1");
        put("b", "2"); // snapshot captured at 3
        node.stop();
        scheduler.runPending();
        writer.runAll(); // saved after the stop: the stopped node no longer compacts
        scheduler.runPending();
        assertEquals(0, raftLog.baseIndex());
        assertEquals(1, store.saved.size());

        restart(0);

        assertEquals(3, raftLog.baseIndex());
        assertArrayEquals(bytes("2"), stateMachine.get("b").orElseThrow());
    }

    @Test
    void theCommitIndexStartsAtTheSnapshotBeforeAnyLeaderIsKnown() throws Exception {
        store.save(new Snapshot(10, 2, snapshotOf("k", "v")));
        startNode(List.of("n2", "n3"), 0);

        assertEquals(10, node.commitIndex());
        assertEquals(10, node.lastApplied());
        assertArrayEquals(bytes("v"), stateMachine.get("k").orElseThrow());
        // The log did not hold entry 10, so it starts after it.
        assertEquals(10, raftLog.baseIndex());
        assertEquals(2, raftLog.lastTerm());
        assertEquals(Role.FOLLOWER, node.status().role());
    }

    @Test
    void aLogWithoutItsSnapshotStopsTheNode() throws Exception {
        raftLog.resetTo(5, 1);
        startSingleNode(0);
        assertEquals(List.of("stopped"), stops);
        CompletableFuture<Applied> write = node.propose(Command.noop());
        scheduler.runPending();
        assertInstanceOf(IllegalStateException.class, failure(write).getCause());
    }

    @Test
    void aLogCompactedPastItsSnapshotStopsTheNode() throws Exception {
        store.save(new Snapshot(3, 1, snapshotOf("k", "v")));
        raftLog.resetTo(5, 1);
        startSingleNode(0);
        assertEquals(List.of("stopped"), stops);
    }

    @Test
    void aSnapshotThatCannotBeSavedStopsTheNode() throws Exception {
        store.failSaves = true;
        startSingleNode(2);
        put("a", "1");
        writer.runAll();
        scheduler.runPending();
        assertEquals(List.of("stopped"), stops);
        assertEquals(0, raftLog.baseIndex());
    }

    /** An Error (typically OutOfMemoryError: a snapshot is a whole copy of the state) is a failed save too. */
    @Test
    void anErrorWhileSavingASnapshotStopsTheNodeInsteadOfBlockingEveryLaterSnapshot() throws Exception {
        store.saveError = new OutOfMemoryError("simulated");
        startSingleNode(2);
        put("a", "1");
        writer.runAll();
        scheduler.runPending();
        assertEquals(List.of("stopped"), stops);
        assertEquals(0, raftLog.baseIndex());
    }

    @Test
    void theOldConstructorRefusesAThreshold() {
        assertThrows(IllegalArgumentException.class, () -> new RaftNode("n1", List.of(), state, raftLog, stateMachine,
                transport, scheduler, new FixedRandom(TIMEOUT), RaftConfig.defaults().withSnapshotThreshold(5)));
    }

    // ---- helpers ----

    private Path logFile() {
        return dir.resolve("log").resolve("raft-log");
    }

    private void startNode(List<String> peers, long threshold) {
        node = new RaftNode("n1", peers, state, raftLog, stateMachine, transport, scheduler, new FixedRandom(TIMEOUT),
                RaftConfig.defaults().withSnapshotThreshold(threshold).withSnapshotChunkBytes(chunkBytes), store, writer);
        node.setStatusListener(new StatusListener() {
            @Override
            public void statusChanged(RaftStatus status) {}

            @Override
            public void stopped() {
                stops.add("stopped");
            }
        });
        node.start();
        scheduler.runPending();
    }

    /** A leader whose log is compacted up to 2 (its NOOP and one write, both on n2); n3 never answered. */
    /** Advances the clock by {@code ms} in heartbeat steps while {@code peer} answers every AppendEntries. */
    private void advanceWhile(String peer, long ms) {
        long step = RaftConfig.defaults().heartbeatInterval().toMillis();
        for (long done = 0; done < ms; done += step) {
            transport.acceptAppendEntries(peer);
            scheduler.runPending();
            scheduler.advance(Math.min(step, ms - done));
        }
    }


    private void startLeaderWithCompactedLog() throws Exception {
        startLeader(2);
        replyAppend("n2", true, 1);
        node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();
        replyAppend("n2", true, 2);
        writer.runAll();
        scheduler.runPending();
        assertEquals(2, raftLog.baseIndex());
        scheduler.advance(RaftConfig.defaults().heartbeatInterval().toMillis());
        assertTrue(countSnapshotsTo("n3") > 0, "n3 needs entry 1, which only the snapshot holds");
    }

    private InstallSnapshotResponse installFrom(String leader, long term, long index, long snapshotTerm, long offset,
            byte[] data, boolean done) throws Exception {
        CompletableFuture<InstallSnapshotResponse> reply = node.onInstallSnapshot(InstallSnapshotRequest.newBuilder()
                .setTerm(term).setLeaderId(leader)
                .setLastIncludedIndex(index).setLastIncludedTerm(snapshotTerm)
                .setOffset(offset).setData(com.google.protobuf.ByteString.copyFrom(data)).setDone(done)
                .build());
        scheduler.runPending();
        assertTrue(reply.isDone());
        return reply.get();
    }

    private RequestVoteResponse voteFrom(String candidate, long term, long lastIndex, long lastTerm) throws Exception {
        CompletableFuture<RequestVoteResponse> reply = node.onRequestVote(RequestVoteRequest.newBuilder()
                .setTerm(term).setCandidateId(candidate).setLastLogIndex(lastIndex).setLastLogTerm(lastTerm).build());
        scheduler.runPending();
        return reply.get();
    }

    private InMemoryTransport.Sent<InstallSnapshotRequest, InstallSnapshotResponse> lastSnapshotTo(String peer) {
        return transport.installSnapshots().reversed().stream()
                .filter(s -> s.peerId().equals(peer))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No InstallSnapshot sent to " + peer));
    }

    private int countSnapshotsTo(String peer) {
        return (int) transport.installSnapshots().stream().filter(s -> s.peerId().equals(peer)).count();
    }

    private void replySnapshot(InMemoryTransport.Sent<InstallSnapshotRequest, InstallSnapshotResponse> sent,
            boolean installed, long nextOffset) {
        sent.reply().complete(InstallSnapshotResponse.newBuilder()
                .setTerm(sent.request().getTerm()).setInstalled(installed).setNextOffset(nextOffset).build());
        scheduler.runPending();
    }

    private AppendEntriesRequest lastAppendTo(String peer) {
        return transport.appendEntries().reversed().stream()
                .filter(s -> s.peerId().equals(peer))
                .findFirst()
                .orElseThrow()
                .request();
    }

    /** The snapshot encoding of applying {@code entries} at indexes 1, 2, ... */
    private static byte[] stateAfter(Entry... entries) {
        KvStateMachine sm = new KvStateMachine();
        for (int i = 0; i < entries.length; i++) {
            sm.apply(EntryCodec.fromProto(i + 1, entries[i]));
        }
        return sm.snapshot().encode();
    }

    private void startSingleNode(long threshold) {
        startNode(List.of(), threshold);
    }

    /** Starts n1 and makes it leader of currentTerm + 1 with n2's PreVote and vote. */
    private void startLeader(long threshold) {
        startNode(List.of("n2", "n3"), threshold);
        scheduler.advance(TIMEOUT);
        for (int round = 0; round < 2; round++) { // PreVote, then the real vote
            transport.lastRequestVoteTo("n2").reply()
                    .complete(RequestVoteResponse.newBuilder().setTerm(state.currentTerm()).setVoteGranted(true).build());
            scheduler.runPending();
        }
        assertEquals(Role.LEADER, node.status().role());
    }

    /** The snapshot reaches the disk, and the node goes down before it changes its log. */
    private void crashAfterSavingInstalled(String leader, long term, long index, long snapshotTerm, byte[] data) {
        store.crashAfterSave = true;
        CompletableFuture<InstallSnapshotResponse> reply = node.onInstallSnapshot(InstallSnapshotRequest.newBuilder()
                .setTerm(term).setLeaderId(leader)
                .setLastIncludedIndex(index).setLastIncludedTerm(snapshotTerm)
                .setData(com.google.protobuf.ByteString.copyFrom(data)).setDone(true)
                .build());
        scheduler.runPending();
        assertInstanceOf(IOException.class, failure(reply).getCause(), "never acknowledged to the leader");
        assertEquals(List.of("stopped"), stops);
        store.crashAfterSave = false;
    }

    private void restart(long threshold) throws IOException {
        restart(List.of(), threshold);
    }

    /** Stops the node and starts a new one over the same log, state and snapshots. */
    private void restart(List<String> peers, long threshold) throws IOException {
        node.stop();
        scheduler.runPending();
        raftLog.close();
        raftLog = RaftLog.open(logFile());
        state = PersistentState.open(dir.resolve("state"));
        stateMachine = new KvStateMachine();
        startNode(peers, threshold);
    }

    private void put(String key, String value) throws Exception {
        CompletableFuture<Applied> result = node.propose(Command.put(key, bytes(value)));
        scheduler.runPending();
        assertTrue(result.isDone(), "a single node commits at once");
        result.get();
    }

    private AppendEntriesResponse appendFrom(String leader, long term, long prevIndex, long prevTerm, long leaderCommit,
            Entry... entries) throws Exception {
        CompletableFuture<AppendEntriesResponse> reply = node.onAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(term).setLeaderId(leader)
                .setPrevLogIndex(prevIndex).setPrevLogTerm(prevTerm).setLeaderCommit(leaderCommit)
                .addAllEntries(List.of(entries))
                .build());
        scheduler.runPending();
        assertTrue(reply.isDone());
        return reply.get();
    }

    private void replyAppend(String peer, boolean success, long matchIndex) {
        var sent = transport.appendEntries().reversed().stream()
                .filter(s -> s.peerId().equals(peer))
                .findFirst()
                .orElseThrow();
        sent.reply().complete(AppendEntriesResponse.newBuilder()
                .setTerm(sent.request().getTerm()).setSuccess(success).setMatchIndex(matchIndex).build());
        scheduler.runPending();
    }

    private int countAppendsTo(String peer) {
        return (int) transport.appendEntries().stream().filter(s -> s.peerId().equals(peer)).count();
    }

    private static Entry put(long term, String key, String value) {
        return Entry.newBuilder().setTerm(term).setType(CommandType.COMMAND_TYPE_PUT).setKey(key)
                .setValue(com.google.protobuf.ByteString.copyFromUtf8(value)).build();
    }

    private static byte[] snapshotOf(String key, String value) {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(new io.github.ncitakovic.raftkv.log.LogEntry(1, 1, Command.put(key, bytes(value))));
        return sm.snapshot().encode();
    }

    private static ExecutionException failure(CompletableFuture<?> future) {
        assertTrue(future.isDone(), "the future should already have failed");
        return assertThrows(ExecutionException.class, future::get);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Runs tasks only when the test says so. */
    private static final class QueuedWriter implements Executor {
        private final List<Runnable> queue = new ArrayList<>();

        @Override
        public void execute(Runnable task) {
            queue.add(task);
        }

        int pending() {
            return queue.size();
        }

        void runAll() {
            List<Runnable> tasks = List.copyOf(queue);
            queue.clear();
            for (Runnable task : tasks) {
                try {
                    task.run();
                } catch (Error e) {
                    // As in a real executor: it ends the task, and nobody else hears of it.
                }
            }
        }
    }

    /** A real snapshot directory that also remembers every snapshot saved, and can be made to fail. */
    private static final class RecordingStore implements SnapshotStore {
        private final SnapshotStore delegate;
        final List<Snapshot> saved = new ArrayList<>();
        boolean failSaves;
        boolean crashAfterSave; // the snapshot is durable, but the node does not get further
        Error saveError;

        RecordingStore(SnapshotStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public Optional<Snapshot> load() throws IOException {
            return delegate.load();
        }

        @Override
        public void save(Snapshot snapshot) throws IOException {
            if (failSaves) {
                throw new IOException("disk full");
            }
            if (saveError != null) {
                throw saveError;
            }
            delegate.save(snapshot);
            saved.add(snapshot);
            if (crashAfterSave) {
                throw new IOException("crash after the snapshot was saved");
            }
        }
    }
}
