package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.store.KvStateMachine;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Group commit on the leader (DESIGN §7, step 4), driven by a fake clock. */
class RaftNodeGroupCommitTest {

    private static final long TIMEOUT = 200;

    @TempDir
    Path dir;

    private PersistentState state;
    private RaftLog raftLog;
    private KvStateMachine stateMachine;
    private FakeScheduler scheduler;
    private InMemoryTransport transport;
    private RaftNode node;

    @BeforeEach
    void setUp() throws IOException {
        state = PersistentState.open(dir.resolve("state"));
        raftLog = RaftLog.open(dir.resolve("raft-log"));
        stateMachine = new KvStateMachine();
        scheduler = new FakeScheduler();
        transport = new InMemoryTransport();
    }

    @AfterEach
    void closeLog() throws IOException {
        raftLog.close();
    }

    @Test
    void proposalsWaitingTogetherAreWrittenWithOneFsync() throws Exception {
        start(List.of(), true);
        long syncs = raftLog.appendSyncs();

        List<CompletableFuture<Applied>> writes = proposeAll(5);
        scheduler.runPending();

        assertEquals(syncs + 1, raftLog.appendSyncs(), "one fsync for the batch");
        for (int i = 0; i < 5; i++) {
            assertEquals(2 + i, writes.get(i).get().index(), "each in the order it was proposed");
            assertArrayEquals(bytes("v" + i), stateMachine.get("k" + i).orElseThrow());
        }
    }

    @Test
    void withoutGroupCommitEveryProposalHasItsOwnFsync() throws Exception {
        start(List.of(), false);
        long syncs = raftLog.appendSyncs();

        List<CompletableFuture<Applied>> writes = proposeAll(5);
        scheduler.runPending();

        assertEquals(syncs + 5, raftLog.appendSyncs());
        assertEquals(6, writes.get(4).get().index());
    }

    @Test
    void proposalsAfterTheFlushGoIntoTheNextBatch() throws Exception {
        start(List.of(), true);
        long syncs = raftLog.appendSyncs();
        proposeAll(3);
        scheduler.runPending();
        CompletableFuture<Applied> later = node.propose(Command.put("later", bytes("x")));
        scheduler.runPending();

        assertEquals(syncs + 2, raftLog.appendSyncs());
        assertEquals(5, later.get().index());
    }

    @Test
    void aBatchIsSentToFollowersInOneAppendEntries() {
        startLeader();
        int before = transport.appendEntries().size();

        proposeAll(4);
        scheduler.runPending();

        List<AppendEntriesRequest> sent = transport.appendEntries().subList(before, transport.appendEntries().size())
                .stream().map(InMemoryTransport.Sent::request).toList();
        assertEquals(2, sent.size(), "one request per follower");
        assertEquals(5, sent.get(0).getEntriesCount(), "the NOOP, not yet acknowledged, and the 4 writes");
    }

    @Test
    void proposalsOfALeaderThatStepsDownBeforeTheFlushAreNotWritten() throws Exception {
        startLeader();
        long last = raftLog.lastIndex();
        List<CompletableFuture<Applied>> writes = proposeAll(3);
        // A leader of a newer term is heard before the batch is written.
        node.onAppendEntries(AppendEntriesRequest.newBuilder()
                .setTerm(state.currentTerm() + 1).setLeaderId("n2")
                .setPrevLogIndex(last).setPrevLogTerm(raftLog.lastTerm()).build());
        scheduler.runPending();

        assertEquals(last, raftLog.lastIndex(), "nothing was written");
        for (CompletableFuture<Applied> write : writes) {
            assertInstanceOf(NotLeaderException.class, failure(write).getCause(), "certainly not written");
        }
    }

    @Test
    void proposalsOfANodeStoppedBeforeTheFlushFailAsNotWritten() throws Exception {
        start(List.of(), true);
        long last = raftLog.lastIndex();
        List<CompletableFuture<Applied>> writes = proposeAll(2);
        node.stop();
        scheduler.runPending();

        assertEquals(last, raftLog.lastIndex());
        for (CompletableFuture<Applied> write : writes) {
            assertInstanceOf(IllegalStateException.class, failure(write).getCause());
        }
    }

    @Test
    void aFailedWriteFailsTheWholeBatchWithAnUnknownOutcomeAndStopsTheNode() throws Exception {
        start(List.of(), true);
        List<CompletableFuture<Applied>> writes = proposeAll(3);
        raftLog.close(); // the next fsync fails
        scheduler.runPending();

        for (CompletableFuture<Applied> write : writes) {
            assertInstanceOf(OutcomeUnknownException.class, failure(write).getCause());
        }
        CompletableFuture<Applied> after = node.propose(Command.noop());
        scheduler.runPending();
        assertInstanceOf(IllegalStateException.class, failure(after).getCause(), "the node stopped");
    }

    @Test
    void groupCommitIsOnByDefault() {
        assertTrue(RaftConfig.defaults().groupCommit());
        assertTrue(!RaftConfig.defaults().withGroupCommit(false).groupCommit());
    }

    // ---- helpers ----

    private void start(List<String> peers, boolean groupCommit) {
        node = new RaftNode("n1", peers, state, raftLog, stateMachine, transport, scheduler, new FixedRandom(TIMEOUT),
                RaftConfig.defaults().withGroupCommit(groupCommit));
        node.start();
        scheduler.runPending();
    }

    /** n1 leads with n2 and n3; neither answers AppendEntries. */
    private void startLeader() {
        start(List.of("n2", "n3"), true);
        scheduler.advance(TIMEOUT);
        for (int round = 0; round < 2; round++) { // PreVote, then the real vote
            transport.lastRequestVoteTo("n2").reply()
                    .complete(RequestVoteResponse.newBuilder().setTerm(state.currentTerm()).setVoteGranted(true).build());
            scheduler.runPending();
        }
        assertEquals(Role.LEADER, node.status().role());
        assertEquals(new LogEntry(1, state.currentTerm(), Command.noop()), raftLog.entry(1));
    }

    private List<CompletableFuture<Applied>> proposeAll(int n) {
        List<CompletableFuture<Applied>> writes = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            writes.add(node.propose(Command.put("k" + i, bytes("v" + i))));
        }
        return writes;
    }

    private static ExecutionException failure(CompletableFuture<?> future) {
        assertTrue(future.isDone(), "the future should already have failed");
        return assertThrows(ExecutionException.class, future::get);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
