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
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.store.KvStateMachine;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Log replication on one node ("n1" in a cluster with n2 and n3), driven by a fake clock. The test
 * plays the peers through {@link InMemoryTransport}: it decides which AppendEntries get an answer
 * and what the answer says.
 */
class RaftNodeReplicationTest {

    private static final long TIMEOUT = 200;
    private static final long HEARTBEAT = RaftConfig.defaults().heartbeatInterval().toMillis();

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
        raftLog = RaftLog.open(dir.resolve("log").resolve("raft-log"));
        stateMachine = new KvStateMachine();
        scheduler = new FakeScheduler();
        transport = new InMemoryTransport();
    }

    @AfterEach
    void closeLog() throws IOException {
        raftLog.close();
    }

    // ---- leader: NOOP and commit ----

    @Test
    void newLeaderAppendsANoopOfItsTermAndSendsIt() {
        startLeader();

        assertEquals(new LogEntry(1, 1, Command.noop()), raftLog.entry(1));
        for (String peer : List.of("n2", "n3")) {
            AppendEntriesRequest request = lastAppendTo(peer);
            assertEquals(0, request.getPrevLogIndex());
            assertEquals(0, request.getPrevLogTerm());
            assertEquals(0, request.getLeaderCommit());
            assertEquals(List.of(EntryCodec.toProto(raftLog.entry(1))), request.getEntriesList());
        }
    }

    @Test
    void entryIsCommittedAndAppliedOnlyOnceAMajorityHasIt() {
        startLeader();
        assertEquals(0, node.commitIndex(), "only the leader has its NOOP");

        replyAppend("n2", true, 1, 0);

        assertEquals(1, node.commitIndex());
        assertEquals(1, node.lastApplied());
        assertEquals(1, stateMachine.lastApplied());
    }

    @Test
    void heartbeatsCarryTheCommitIndex() {
        startLeader();
        replyAppend("n2", true, 1, 0);

        scheduler.advance(HEARTBEAT);

        AppendEntriesRequest heartbeat = lastAppendTo("n2");
        assertEquals(1, heartbeat.getPrevLogIndex());
        assertEquals(1, heartbeat.getPrevLogTerm());
        assertEquals(1, heartbeat.getLeaderCommit());
        assertEquals(0, heartbeat.getEntriesCount());
    }

    @Test
    void entriesOfAnEarlierTermAreNotCommittedByCountingReplicas() throws Exception {
        // n1 holds entry 1 from term 1 and leads term 2, so its log is [1: t1, 2: t2 NOOP].
        raftLog.append(1, Command.put("a", bytes("1")));
        state.advanceTerm(1);
        startLeader();
        assertEquals(2, state.currentTerm());

        // n2 confirms only entry 1: it is on a majority (n1, n2), but from an older term (Figure 8).
        replyAppend("n2", true, 1, 0);
        assertEquals(0, node.commitIndex());
        assertTrue(stateMachine.get("a").isEmpty());

        // Once the term-2 NOOP is on a majority, both entries are committed.
        replyAppend("n2", true, 2, 0);
        assertEquals(2, node.commitIndex());
        assertArrayEquals(bytes("1"), stateMachine.get("a").orElseThrow());
    }

    @Test
    void lateReplyDoesNotLowerMatchIndex() throws Exception {
        startLeader();
        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();
        replyAppend("n2", true, 2, 0);
        assertTrue(put.isDone());

        // An older reply (for the NOOP alone) arrives last; then n2 falls silent.
        AppendEntriesRequest before = lastAppendTo("n2");
        int sentBefore = transport.appendEntries().size();
        replyFirstPendingAppend("n2", true, 1, 0);

        assertEquals(2, node.commitIndex());
        assertEquals(sentBefore, transport.appendEntries().size(), "nothing to resend");
        scheduler.advance(HEARTBEAT);
        assertEquals(2, lastAppendTo("n2").getPrevLogIndex(), "nextIndex is still 3");
        assertEquals(before.getTerm(), lastAppendTo("n2").getTerm());
    }

    // ---- leader: bringing a follower up to date ----

    @Test
    void laggingFollowerIsBroughtUpToDateFromItsConflictIndex() throws Exception {
        raftLog.append(1, Command.put("a", bytes("1")));
        raftLog.append(1, Command.put("b", bytes("2")));
        raftLog.append(1, Command.put("c", bytes("3")));
        state.advanceTerm(1);
        startLeader(); // term 2, NOOP at index 4; nextIndex starts at 4

        AppendEntriesRequest first = lastAppendTo("n2");
        assertEquals(3, first.getPrevLogIndex());
        assertEquals(1, first.getPrevLogTerm());

        // n2's log is empty: it rejects and points to index 1.
        replyAppend("n2", false, 0, 1);
        AppendEntriesRequest retry = lastAppendTo("n2");
        assertEquals(0, retry.getPrevLogIndex());
        assertEquals(4, retry.getEntriesCount());

        replyAppend("n2", true, 4, 0);
        assertEquals(4, node.commitIndex());
        assertEquals(3, stateMachine.size());
    }

    @Test
    void staleRejectionDoesNotMoveNextIndexBelowWhatTheFollowerHas() {
        startLeader(); // first AppendEntries to n2 (the NOOP), still unanswered
        scheduler.advance(HEARTBEAT); // the same entries again, as the heartbeat
        replyAppend("n2", true, 1, 0); // the second one succeeds: nextIndex 2, matchIndex 1
        int sentBefore = transport.appendEntries().size();

        replyFirstPendingAppend("n2", false, 0, 1); // a rejection of the first arrives late

        assertEquals(sentBefore, transport.appendEntries().size(), "no resend from index 1");
        scheduler.advance(HEARTBEAT);
        assertEquals(1, lastAppendTo("n2").getPrevLogIndex());
    }

    @Test
    void longLogIsSentInBatchesWithoutWaitingForHeartbeats() throws Exception {
        int entries = RaftNode.MAX_ENTRIES_PER_REQUEST + 10;
        for (int i = 0; i < entries; i++) {
            raftLog.append(1, Command.put("k" + i, bytes("v")));
        }
        state.advanceTerm(1);
        startLeader();
        replyAppend("n2", false, 0, 1);

        AppendEntriesRequest firstBatch = lastAppendTo("n2");
        assertEquals(RaftNode.MAX_ENTRIES_PER_REQUEST, firstBatch.getEntriesCount());
        replyAppend("n2", true, RaftNode.MAX_ENTRIES_PER_REQUEST, 0);

        AppendEntriesRequest secondBatch = lastAppendTo("n2");
        assertEquals(RaftNode.MAX_ENTRIES_PER_REQUEST, secondBatch.getPrevLogIndex());
        assertEquals(11, secondBatch.getEntriesCount()); // the rest, NOOP included
        replyAppend("n2", true, entries + 1, 0);
        assertEquals(entries + 1, node.commitIndex());
    }

    /**
     * gRPC refuses a message above 4 MiB (its default). A follower that needs several large values must
     * still get requests it can receive, or it would never catch up.
     */
    @Test
    void largeEntriesAreSplitSoThatEveryRequestFitsInAGrpcMessage() throws Exception {
        int grpcLimit = 4 * 1024 * 1024;
        byte[] largest = new byte[1024 * 1024]; // the largest value and key a client may write
        int entries = 6;
        for (int i = 0; i < entries; i++) {
            raftLog.append(1, Command.put("k".repeat(1023) + i, largest));
        }
        state.advanceTerm(1);
        startLeader(); // NOOP at index 7
        replyAppend("n2", false, 0, 1); // n2's log is empty

        long received = 0;
        while (received < entries + 1) {
            AppendEntriesRequest request = lastAppendTo("n2");
            assertTrue(request.getSerializedSize() <= grpcLimit, "request of " + request.getSerializedSize() + " bytes");
            assertEquals(received, request.getPrevLogIndex());
            assertTrue(request.getEntriesCount() > 0, "an entry of the largest size is still sent");
            received += request.getEntriesCount();
            replyAppend("n2", true, received, 0);
        }
        assertEquals(entries + 1, node.commitIndex());
    }

    /**
     * On a slow link a copy of a large entry with every heartbeat would leave no room for any of them
     * to arrive. While one is on its way, the follower gets heartbeats without entries instead.
     */
    @Test
    void aLargeEntryIsNotSentAgainWhileItIsOnItsWay() throws Exception {
        CompletableFuture<Applied> put = proposeLargeAsLeader();
        var large = lastSentTo("n2");
        assertEquals(1, large.request().getEntriesCount());

        scheduler.advance(HEARTBEAT);
        assertEquals(0, lastAppendTo("n2").getEntriesCount());
        assertEquals(1, lastAppendTo("n2").getPrevLogIndex());
        int sent = transport.appendEntries().size();
        replyAppend("n2", true, 1, 0); // the heartbeat's answer: nothing more to do until the entry arrives
        assertEquals(sent, transport.appendEntries().size(), "no exchange of empty requests without a pause");

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();
        assertEquals(0, lastAppendTo("n2").getEntriesCount());
        replyAppend("n2", true, 1, 0);
        assertEquals(1, done(read), "a request without entries confirms a read");

        CompletableFuture<Applied> next = node.propose(Command.put("b", bytes("2")));
        scheduler.runPending();
        complete(large, true, 2, 0);
        assertEquals(2, done(put).index());
        assertEquals(1, lastAppendTo("n2").getEntriesCount(), "what waited follows at once");
        replyAppend("n2", true, 3, 0);
        assertEquals(3, done(next).index());
    }

    @Test
    void aLargeEntryIsSentAgainOnceItsRequestFailed() {
        proposeLargeAsLeader();
        lastSentTo("n2").reply().completeExceptionally(new IOException("unreachable"));
        scheduler.advance(HEARTBEAT);
        assertEquals(1, lastAppendTo("n2").getEntriesCount());
    }

    @Test
    void aLargeEntryIsSentAgainOnceItsAnswerIsOverdue() {
        proposeLargeAsLeader();
        long timeout = RaftNode.LARGE_REQUEST_TIMEOUT.toMillis();
        for (long t = HEARTBEAT; t < timeout; t += HEARTBEAT) {
            scheduler.advance(HEARTBEAT);
            assertEquals(0, lastAppendTo("n2").getEntriesCount(), "after " + t + " ms");
            replyAppend("n2", true, 1, 0); // keeps the leader in place (check-quorum)
        }
        scheduler.advance(HEARTBEAT);
        assertEquals(1, lastAppendTo("n2").getEntriesCount());
    }

    @Test
    void aFollowerWhoseLogDiffersGetsTheRightEntriesAtOnceDespiteALargeRequestOnItsWay() {
        proposeLargeAsLeader();
        scheduler.advance(HEARTBEAT);
        replyAppend("n3", false, 0, 1); // to the heartbeat: n3 does not even hold entry 1
        assertEquals(0, lastAppendTo("n3").getPrevLogIndex());
        assertTrue(lastAppendTo("n3").getEntriesCount() > 0);
    }

    /** A leader of three whose NOOP n2 holds; its next entry, of the largest size, is on its way. */
    private CompletableFuture<Applied> proposeLargeAsLeader() {
        startLeader();
        replyAppend("n2", true, 1, 0);
        CompletableFuture<Applied> put = node.propose(Command.put("big", new byte[1024 * 1024]));
        scheduler.runPending();
        return put;
    }

    // ---- proposals ----

    @Test
    void proposalCompletesOnlyWhenCommittedAndApplied() throws Exception {
        startLeader();
        replyAppend("n2", true, 1, 0);

        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();
        assertEquals(List.of(EntryCodec.toProto(raftLog.entry(2))), lastAppendTo("n2").getEntriesList(),
                "sent at once, not at the next heartbeat");
        assertFalse(put.isDone());
        assertTrue(stateMachine.get("a").isEmpty());

        replyAppend("n2", true, 2, 0);

        assertEquals(new Applied(2, false), done(put));
        assertArrayEquals(bytes("1"), stateMachine.get("a").orElseThrow());

        CompletableFuture<Applied> delete = node.propose(Command.delete("a"));
        scheduler.runPending();
        replyAppend("n3", true, 3, 0);
        assertEquals(new Applied(3, true), done(delete));
    }

    @Test
    void proposalToAFollowerFailsWithTheLeaderAsHintAndWritesNothing() throws Exception {
        startNode(List.of("n2", "n3"));
        appendFrom("n2", 1, 0, 0, 0);

        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();

        ExecutionException e = failure(put);
        NotLeaderException notLeader = assertInstanceOf(NotLeaderException.class, e.getCause());
        assertEquals(Optional.of("n2"), notLeader.leaderId());
        assertEquals(0, raftLog.lastIndex());
    }

    @Test
    void leaderThatStepsDownFailsWaitingProposalsWithOutcomeUnknown() throws Exception {
        startLeader();
        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();

        appendFrom("n3", 5, 0, 0, 0); // a leader of a newer term

        ExecutionException e = failure(put);
        assertInstanceOf(OutcomeUnknownException.class, e.getCause());
        assertEquals(Role.FOLLOWER, node.status().role());
    }

    @Test
    void stoppedNodeFailsWaitingProposalsWithOutcomeUnknown() {
        startLeader();
        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();

        node.stop();
        scheduler.runPending();

        ExecutionException e = failure(put);
        assertInstanceOf(OutcomeUnknownException.class, e.getCause());
    }

    @Test
    void singleNodeClusterCommitsAtOnce() throws Exception {
        startNode(List.of());
        scheduler.advance(TIMEOUT);
        assertEquals(Role.LEADER, node.status().role());
        assertEquals(1, node.commitIndex(), "its NOOP");

        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();

        assertEquals(new Applied(2, false), done(put));
    }

    // ---- follower ----

    @Test
    void followerAppliesEntriesOnlyUpToTheLeadersCommitIndex() throws Exception {
        startNode(List.of("n2", "n3"));

        AppendEntriesResponse reply = appendFrom("n2", 1, 0, 0, 1, put(1, "a", "1"), put(1, "b", "2"));

        assertTrue(reply.getSuccess());
        assertEquals(2, reply.getMatchIndex());
        assertEquals(1, node.commitIndex());
        assertTrue(stateMachine.get("a").isPresent());
        assertTrue(stateMachine.get("b").isEmpty(), "not committed yet");

        appendFrom("n2", 1, 2, 1, 2);
        assertTrue(stateMachine.get("b").isPresent());
    }

    @Test
    void restartedFollowerRebuildsItsStateFromTheLogOnceTheCommitIndexIsKnown() throws Exception {
        raftLog.append(1, Command.put("a", bytes("1")));
        raftLog.append(1, Command.put("b", bytes("2")));
        state.advanceTerm(1);
        startNode(List.of("n2", "n3"));
        assertEquals(0, node.commitIndex(), "the commit index is not stored");

        appendFrom("n2", 1, 2, 1, 2);

        assertEquals(2, stateMachine.lastApplied());
        assertArrayEquals(bytes("2"), stateMachine.get("b").orElseThrow());
    }

    @Test
    void followerRejectingALogMismatchStillFollowsTheLeader() throws Exception {
        startNode(List.of("n2", "n3"));

        AppendEntriesResponse reply = appendFrom("n2", 2, 5, 2, 0);

        assertFalse(reply.getSuccess());
        assertEquals(1, reply.getConflictIndex());
        assertEquals(new RaftStatus(Role.FOLLOWER, 2, Optional.of("n2")), node.status());
    }

    @Test
    void requestThatWouldDeleteACommittedEntryStopsTheNode() throws Exception {
        startNode(List.of("n2", "n3"));
        appendFrom("n2", 1, 0, 0, 2, put(1, "a", "1"), put(1, "b", "2"));
        assertEquals(2, node.commitIndex());

        CompletableFuture<AppendEntriesResponse> reply = node.onAppendEntries(request("n2", 2, 1, 1, 2, put(2, "x", "9")));
        scheduler.runPending();

        failure(reply);
        assertEquals(2, raftLog.lastIndex());
        assertEquals(1, raftLog.termAt(2), "the committed entry is still there");
        CompletableFuture<Applied> put = node.propose(Command.put("c", bytes("3")));
        scheduler.runPending();
        assertInstanceOf(IllegalStateException.class, failure(put).getCause(),
                "the node has stopped");
    }

    // ---- reads (ReadIndex) ----

    @Test
    void newLeaderDoesNotServeReadsBeforeItsNoopIsCommitted() {
        startLeader();
        assertEquals(0, node.commitIndex());

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();

        assertInstanceOf(LeaderNotReadyException.class, failure(read).getCause());
    }

    @Test
    void readIsAnsweredOnlyAfterAMajorityConfirmsTheLeadershipAgain() throws Exception {
        startLeader();
        replyAppend("n2", true, 1, 0); // NOOP committed
        int sentBefore = transport.appendEntries().size();

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();
        assertEquals(sentBefore + 2, transport.appendEntries().size(), "a heartbeat round at once");
        assertFalse(read.isDone());

        replyAppend("n3", false, 0, 1); // a rejection in our term still confirms the leadership
        assertEquals(1L, done(read));
    }

    @Test
    void answersToRequestsSentBeforeTheReadDoNotConfirmIt() throws Exception {
        startLeader();
        replyAppend("n2", true, 1, 0);
        scheduler.advance(HEARTBEAT); // heartbeats to n2 and n3, still unanswered

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();
        replyFirstPendingAppend("n3", true, 1, 0); // the older heartbeat
        assertFalse(read.isDone(), "that heartbeat left before the read arrived");

        replyAppend("n3", true, 1, 0); // the one sent for the read
        assertEquals(1L, done(read));
    }

    @Test
    void readIndexIsTheCommitIndexWhenTheReadArrives() throws Exception {
        startLeader();
        replyAppend("n2", true, 1, 0);
        CompletableFuture<Applied> put = node.propose(Command.put("a", bytes("1")));
        scheduler.runPending();
        replyAppend("n2", true, 2, 0);
        assertTrue(put.isDone());

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();
        replyAppend("n2", true, 2, 0);

        assertEquals(2L, done(read));
        assertTrue(stateMachine.lastApplied() >= 2);
    }

    @Test
    void deposedLeaderFailsItsWaitingReadWithNotLeader() {
        startLeader();
        replyAppend("n2", true, 1, 0);
        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();

        // n2 has moved on to a newer term: the answer deposes us instead of confirming the read.
        var sent = lastSentTo("n2");
        sent.reply().complete(AppendEntriesResponse.newBuilder().setTerm(sent.request().getTerm() + 1).build());
        scheduler.runPending();

        assertInstanceOf(NotLeaderException.class, failure(read).getCause());
        assertEquals(Role.FOLLOWER, node.status().role());
    }

    @Test
    void readOnAFollowerFailsWithTheLeaderAsHint() throws Exception {
        startNode(List.of("n2", "n3"));
        appendFrom("n2", 1, 0, 0, 0);

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();

        NotLeaderException e = assertInstanceOf(NotLeaderException.class, failure(read).getCause());
        assertEquals(Optional.of("n2"), e.leaderId());
    }

    @Test
    void singleNodeLeadsAtOnceAndServesReadsWithoutWaiting() throws Exception {
        startNode(List.of());
        assertEquals(Role.LEADER, node.status().role(), "no election timeout to wait out");

        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();

        assertEquals(1L, done(read));
    }

    @Test
    void stoppedLeaderFailsItsWaitingRead() {
        startLeader();
        replyAppend("n2", true, 1, 0);
        CompletableFuture<Long> read = node.readIndex();
        scheduler.runPending();

        node.stop();
        scheduler.runPending();

        assertInstanceOf(IllegalStateException.class, failure(read).getCause());
    }

    // ---- helpers ----

    private void startNode(List<String> peers) {
        node = new RaftNode("n1", peers, state, raftLog, stateMachine, transport, scheduler,
                new FixedRandom(TIMEOUT), RaftConfig.defaults());
        node.start();
        scheduler.runPending();
    }

    /** Starts n1 and makes it leader of currentTerm + 1 with n2's PreVote and vote. */
    private void startLeader() {
        startNode(List.of("n2", "n3"));
        scheduler.advance(TIMEOUT);
        transport.lastRequestVoteTo("n2").reply()
                .complete(RequestVoteResponse.newBuilder().setTerm(state.currentTerm()).setVoteGranted(true).build());
        scheduler.runPending();
        transport.lastRequestVoteTo("n2").reply()
                .complete(RequestVoteResponse.newBuilder().setTerm(state.currentTerm()).setVoteGranted(true).build());
        scheduler.runPending();
        assertEquals(Role.LEADER, node.status().role());
    }

    private InMemoryTransport.Sent<AppendEntriesRequest, AppendEntriesResponse> lastSentTo(String peer) {
        return transport.appendEntries().reversed().stream()
                .filter(s -> s.peerId().equals(peer))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No AppendEntries sent to " + peer));
    }

    private AppendEntriesRequest lastAppendTo(String peer) {
        return lastSentTo(peer).request();
    }

    /** {@code peer} answers the latest AppendEntries sent to it, in the leader's term. */
    private void replyAppend(String peer, boolean success, long matchIndex, long conflictIndex) {
        complete(lastSentTo(peer), success, matchIndex, conflictIndex);
    }

    /** {@code peer} answers the oldest AppendEntries to it that is still unanswered. */
    private void replyFirstPendingAppend(String peer, boolean success, long matchIndex, long conflictIndex) {
        var sent = transport.appendEntries().stream()
                .filter(s -> s.peerId().equals(peer) && !s.reply().isDone())
                .findFirst()
                .orElseThrow();
        complete(sent, success, matchIndex, conflictIndex);
    }

    private void complete(InMemoryTransport.Sent<AppendEntriesRequest, AppendEntriesResponse> sent,
            boolean success, long matchIndex, long conflictIndex) {
        sent.reply().complete(AppendEntriesResponse.newBuilder()
                .setTerm(sent.request().getTerm())
                .setSuccess(success)
                .setMatchIndex(matchIndex)
                .setConflictIndex(conflictIndex)
                .build());
        scheduler.runPending();
    }

    /** An AppendEntries from {@code leader} arrives at n1. */
    private AppendEntriesResponse appendFrom(String leader, long term, long prevIndex, long prevTerm, long leaderCommit,
            Entry... entries) throws Exception {
        CompletableFuture<AppendEntriesResponse> reply =
                node.onAppendEntries(request(leader, term, prevIndex, prevTerm, leaderCommit, entries));
        scheduler.runPending();
        return done(reply);
    }

    private static AppendEntriesRequest request(String leader, long term, long prevIndex, long prevTerm,
            long leaderCommit, Entry... entries) {
        return AppendEntriesRequest.newBuilder()
                .setTerm(term).setLeaderId(leader)
                .setPrevLogIndex(prevIndex).setPrevLogTerm(prevTerm).setLeaderCommit(leaderCommit)
                .addAllEntries(List.of(entries))
                .build();
    }

    private static Entry put(long term, String key, String value) {
        return Entry.newBuilder().setTerm(term).setType(CommandType.COMMAND_TYPE_PUT).setKey(key)
                .setValue(com.google.protobuf.ByteString.copyFromUtf8(value)).build();
    }

    /** The value of a future that must already be complete: with a fake clock nothing completes later. */
    private static <T> T done(CompletableFuture<T> future) throws Exception {
        assertTrue(future.isDone(), "the future should already be complete");
        return future.get();
    }

    /** The failure of a future that must already have failed. */
    private static ExecutionException failure(CompletableFuture<?> future) {
        assertTrue(future.isDone(), "the future should already have failed");
        return assertThrows(ExecutionException.class, future::get);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
