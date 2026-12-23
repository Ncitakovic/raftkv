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

    @Test
    void aLeaderDoesNotSendAFollowerEntriesThatAreCompacted() throws Exception {
        startLeader(2); // n3 never answers: its nextIndex stays at 1
        replyAppend("n2", true, 1);
        node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();
        replyAppend("n2", true, 2);
        writer.runAll();
        scheduler.runPending();
        assertEquals(2, raftLog.baseIndex());
        int sentToN3 = countAppendsTo("n3");

        scheduler.advance(RaftConfig.defaults().heartbeatInterval().toMillis()); // no exception on the Raft thread

        assertEquals(sentToN3, countAppendsTo("n3"), "nothing to send until InstallSnapshot exists");
        assertEquals(Role.LEADER, node.status().role());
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
                RaftConfig.defaults().withSnapshotThreshold(threshold), store, writer);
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

    /** Stops the node and starts a new one over the same log, state and snapshots. */
    private void restart(long threshold) throws IOException {
        node.stop();
        scheduler.runPending();
        raftLog.close();
        raftLog = RaftLog.open(logFile());
        state = PersistentState.open(dir.resolve("state"));
        stateMachine = new KvStateMachine();
        startSingleNode(threshold);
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
            tasks.forEach(Runnable::run);
        }
    }

    /** A real snapshot directory that also remembers every snapshot saved, and can be made to fail. */
    private static final class RecordingStore implements SnapshotStore {
        private final SnapshotStore delegate;
        final List<Snapshot> saved = new ArrayList<>();
        boolean failSaves;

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
            delegate.save(snapshot);
            saved.add(snapshot);
        }
    }
}
