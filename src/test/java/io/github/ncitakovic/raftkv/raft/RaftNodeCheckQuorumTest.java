package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.log.Command;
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

/** A leader steps down when a majority has not answered it within electionTimeoutMax (DESIGN §7, step 4). */
class RaftNodeCheckQuorumTest {

    private static final long TIMEOUT = 200;
    private static final long WINDOW = RaftConfig.defaults().electionTimeoutMax().toMillis(); // 300
    private static final long HEARTBEAT = RaftConfig.defaults().heartbeatInterval().toMillis(); // 50

    @TempDir
    Path dir;

    private PersistentState state;
    private RaftLog raftLog;
    private FakeScheduler scheduler;
    private InMemoryTransport transport;
    private RaftNode node;

    @BeforeEach
    void setUp() throws IOException {
        state = PersistentState.open(dir.resolve("state"));
        raftLog = RaftLog.open(dir.resolve("raft-log"));
        scheduler = new FakeScheduler();
        transport = new InMemoryTransport();
    }

    @AfterEach
    void closeLog() throws IOException {
        raftLog.close();
    }

    @Test
    void aLeaderNobodyAnswersStepsDownAfterTheMaximumElectionTimeout() {
        startLeader(List.of("n2", "n3"));
        long term = state.currentTerm();

        scheduler.advance(WINDOW - 1);
        assertEquals(Role.LEADER, node.status().role(), "a new leader gets a full window");
        scheduler.advance(1);

        assertEquals(new RaftStatus(Role.FOLLOWER, term, Optional.empty()), node.status());
        assertEquals(term, state.currentTerm(), "stepping down does not start a new term");
    }

    @Test
    void aLeaderThatAMajorityAnswersStaysLeader() {
        startLeader(List.of("n2", "n3"));

        advanceWhileAnswering("n2", 10 * WINDOW); // n3 never answers: 2 of 3 is a majority

        assertEquals(Role.LEADER, node.status().role());
    }

    @Test
    void aLeaderStepsDownOneWindowAfterTheMajorityLastAnswered() {
        startLeader(List.of("n2", "n3"));
        advanceWhileAnswering("n2", 1000); // the last answer came at 950; the heartbeat of 1000 is unanswered

        scheduler.advance(950 + WINDOW - 1000 - 1);
        assertEquals(Role.LEADER, node.status().role());
        scheduler.advance(1);
        assertEquals(Role.FOLLOWER, node.status().role());
    }

    @Test
    void oneAnsweringPeerOfFourIsNotAMajorityOfFive() {
        startLeader(List.of("n2", "n3", "n4", "n5"));

        advanceWhileAnswering("n2", WINDOW);

        assertEquals(Role.FOLLOWER, node.status().role(), "2 of 5");
    }

    @Test
    void failedCallsAreNotAnswers() {
        startLeader(List.of("n2", "n3"));

        for (long t = 0; t < WINDOW; t += HEARTBEAT) {
            for (var sent : transport.appendEntries()) {
                sent.reply().completeExceptionally(new IOException("unreachable"));
            }
            scheduler.runPending();
            scheduler.advance(HEARTBEAT);
        }

        assertEquals(Role.FOLLOWER, node.status().role());
    }

    @Test
    void steppingDownFailsWaitingProposalsAndRefusesNewOnes() throws Exception {
        startLeader(List.of("n2", "n3"));
        CompletableFuture<Applied> waiting = node.propose(Command.put("k", "v".getBytes(StandardCharsets.UTF_8)));
        scheduler.runPending();

        scheduler.advance(WINDOW);

        assertInstanceOf(OutcomeUnknownException.class, failure(waiting).getCause(), "it was written, maybe replicated");
        CompletableFuture<Applied> refused = node.propose(Command.noop());
        scheduler.runPending();
        assertInstanceOf(NotLeaderException.class, failure(refused).getCause());
    }

    @Test
    void aSingleNodeLeaderNeverStepsDown() {
        node = newNode(List.of());
        node.start();
        scheduler.runPending();
        scheduler.advance(TIMEOUT);
        assertEquals(Role.LEADER, node.status().role());

        scheduler.advance(10 * WINDOW);

        assertEquals(Role.LEADER, node.status().role());
    }

    // ---- helpers ----

    private RaftNode newNode(List<String> peers) {
        return new RaftNode("n1", peers, state, raftLog, new KvStateMachine(), transport, scheduler,
                new FixedRandom(TIMEOUT), RaftConfig.defaults());
    }

    /** n1 wins PreVote and vote with n2's help; nobody has answered an AppendEntries yet. */
    private void startLeader(List<String> peers) {
        node = newNode(peers);
        node.start();
        scheduler.runPending();
        scheduler.advance(TIMEOUT);
        for (int round = 0; round < 2; round++) {
            for (String peer : peers.subList(0, peers.size() / 2)) {
                transport.lastRequestVoteTo(peer).reply()
                        .complete(RequestVoteResponse.newBuilder().setTerm(state.currentTerm()).setVoteGranted(true).build());
            }
            scheduler.runPending();
        }
        assertEquals(Role.LEADER, node.status().role());
    }

    private void advanceWhileAnswering(String peer, long ms) {
        for (long done = 0; done < ms; done += HEARTBEAT) {
            transport.acceptAppendEntries(peer);
            scheduler.runPending();
            scheduler.advance(Math.min(HEARTBEAT, ms - done));
        }
    }

    private static ExecutionException failure(CompletableFuture<?> future) {
        assertTrue(future.isDone(), "the future should already have failed");
        return assertThrows(ExecutionException.class, future::get);
    }
}
