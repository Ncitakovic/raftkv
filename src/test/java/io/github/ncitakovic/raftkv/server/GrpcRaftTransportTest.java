package io.github.ncitakovic.raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.Entry;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotResponse;
import io.github.ncitakovic.raftkv.api.v1.RaftGrpc;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteRequest;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.raft.ExecutorScheduler;
import io.github.ncitakovic.raftkv.raft.PersistentState;
import io.github.ncitakovic.raftkv.raft.RaftConfig;
import io.github.ncitakovic.raftkv.raft.RaftNode;
import io.github.ncitakovic.raftkv.raft.RaftStatus;
import io.github.ncitakovic.raftkv.raft.Role;
import io.github.ncitakovic.raftkv.store.KvStateMachine;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The gRPC layer end to end: {@link GrpcRaftTransport} → in-process gRPC → {@link RaftService} →
 * a real {@link RaftNode} on its own Raft thread. Waits only on futures with a timeout; never sleeps.
 */
class GrpcRaftTransportTest {

    /** Long timeouts, so node "b" never starts its own election during a test. */
    private static final RaftConfig QUIET =
            new RaftConfig(Duration.ofSeconds(60), Duration.ofSeconds(120), Duration.ofSeconds(1));
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);

    @TempDir
    Path dir;

    private final List<Server> servers = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();
    private ExecutorScheduler scheduler;
    private RaftNode nodeB;
    private GrpcRaftTransport transport;
    private String nodeBServer;
    /** The transport's clock in tests that replace channels; set by hand, never waited for. */
    private final AtomicLong nanos = new AtomicLong();
    private RaftLog raftLog;

    @BeforeEach
    void setUp() throws Exception {
        PersistentState state = PersistentState.open(dir);
        scheduler = ExecutorScheduler.singleThread("raft-b");
        // b's own outgoing RPCs are never used in these tests.
        GrpcRaftTransport unused = transport(Map.of(), CALL_TIMEOUT);
        raftLog = RaftLog.open(dir.resolve("raft-log"));
        nodeB = new RaftNode("b", List.of("a", "c"), state, raftLog, new KvStateMachine(),
                unused, scheduler, new SplittableRandom(1), QUIET);
        nodeB.start();

        String name = InProcessServerBuilder.generateName();
        servers.add(InProcessServerBuilder.forName(name).addService(new RaftService(nodeB)).build().start());
        nodeBServer = name;
        transport = transport(Map.of("b", () -> channel(name)), CALL_TIMEOUT);
    }

    @AfterEach
    void tearDown() throws Exception {
        transport.close();
        channels.forEach(ManagedChannel::shutdownNow);
        servers.forEach(Server::shutdownNow);
        scheduler.close();
        raftLog.close();
    }

    private ManagedChannel channel(String serverName) {
        ManagedChannel channel = InProcessChannelBuilder.forName(serverName).build();
        channels.add(channel);
        return channel;
    }

    private GrpcRaftTransport transport(Map<String, Supplier<ManagedChannel>> factories, Duration callTimeout) {
        return new GrpcRaftTransport(factories, callTimeout, RECONNECT_AFTER, nanos::get);
    }

    private static final Duration RECONNECT_AFTER = Duration.ofSeconds(1);

    private void clockAt(long millis) {
        nanos.set(TimeUnit.MILLISECONDS.toNanos(millis));
    }

    private static RequestVoteRequest vote() {
        return RequestVoteRequest.newBuilder().setTerm(1).setCandidateId("a").build();
    }

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(10, TimeUnit.SECONDS);
    }

    private static Status.Code failureCode(CompletableFuture<?> future) {
        ExecutionException e = assertThrows(ExecutionException.class, () -> await(future));
        return Status.fromThrowable(e.getCause()).getCode();
    }

    @Test
    void requestVoteReachesTheNodeAndItsAnswerComesBack() throws Exception {
        RequestVoteResponse response = await(transport.requestVote("b", RequestVoteRequest.newBuilder()
                .setTerm(1).setCandidateId("a").build()));

        assertTrue(response.getVoteGranted());
        assertEquals(1, response.getTerm());
    }

    @Test
    void secondCandidateInTheSameTermIsRefusedOverGrpc() throws Exception {
        await(transport.requestVote("b", RequestVoteRequest.newBuilder().setTerm(1).setCandidateId("a").build()));

        RequestVoteResponse response = await(transport.requestVote("b", RequestVoteRequest.newBuilder()
                .setTerm(1).setCandidateId("c").build()));

        assertFalse(response.getVoteGranted());
    }

    @Test
    void heartbeatMakesTheNodeFollowTheLeader() throws Exception {
        AppendEntriesResponse response = await(transport.appendEntries("b", AppendEntriesRequest.newBuilder()
                .setTerm(3).setLeaderId("a").build()));

        assertTrue(response.getSuccess());
        assertEquals(3, response.getTerm());
        assertEquals(new RaftStatus(Role.FOLLOWER, 3, Optional.of("a")), nodeB.status());
    }

    @Test
    void snapshotChunkReachesTheNodeAndItAsksForTheNext() throws Exception {
        InstallSnapshotResponse response = await(transport.installSnapshot("b", InstallSnapshotRequest.newBuilder()
                .setTerm(2).setLeaderId("a").setLastIncludedIndex(10).setLastIncludedTerm(2)
                .setOffset(0).setData(ByteString.copyFrom(new byte[] {1, 2, 3})).setDone(false)
                .build()));

        assertFalse(response.getInstalled());
        assertEquals(3, response.getNextOffset());
        assertEquals(2, response.getTerm());
        assertEquals(new RaftStatus(Role.FOLLOWER, 2, Optional.of("a")), nodeB.status());
    }

    @Test
    void stoppedNodeAnswersUnavailable() {
        nodeB.stop();

        CompletableFuture<AppendEntriesResponse> call = transport.appendEntries("b",
                AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("a").build());

        assertEquals(Status.Code.UNAVAILABLE, failureCode(call));
    }

    @Test
    void callToAPeerThatNeverAnswersFailsAtTheDeadline() throws Exception {
        String name = InProcessServerBuilder.generateName();
        servers.add(InProcessServerBuilder.forName(name).addService(new RaftGrpc.RaftImplBase() {
            @Override
            public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responses) {
                // Never answers, like a peer that hangs.
            }
        }).build().start());
        try (GrpcRaftTransport toHangingPeer = transport(Map.of("x", () -> channel(name)),
                Duration.ofMillis(50))) {
            CompletableFuture<RequestVoteResponse> call = toHangingPeer.requestVote("x",
                    RequestVoteRequest.newBuilder().setTerm(1).setCandidateId("a").build());

            assertEquals(Status.Code.DEADLINE_EXCEEDED, failureCode(call));
        }
    }

    /** On a slow link a large value cannot arrive within the deadline of a heartbeat, however often it is sent. */
    @Test
    void onlyALargeAppendEntriesGetsALongerDeadline() throws Exception {
        List<Long> remainingMs = new ArrayList<>();
        String name = InProcessServerBuilder.generateName();
        servers.add(InProcessServerBuilder.forName(name).directExecutor().addService(new RaftGrpc.RaftImplBase() {
            @Override
            public void appendEntries(AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> responses) {
                remainingMs.add(Context.current().getDeadline().timeRemaining(TimeUnit.MILLISECONDS));
                responses.onNext(AppendEntriesResponse.getDefaultInstance());
                responses.onCompleted();
            }
        }).build().start());
        Duration callTimeout = Duration.ofMillis(500);
        try (GrpcRaftTransport toPeer = transport(Map.of("x", () -> channel(name)), callTimeout)) {
            await(toPeer.appendEntries("x", AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("a").build()));
            await(toPeer.appendEntries("x", AppendEntriesRequest.newBuilder().setTerm(1).setLeaderId("a")
                    .addEntries(Entry.newBuilder().setValue(ByteString.copyFrom(new byte[1024 * 1024]))).build()));
        }
        assertTrue(remainingMs.get(0) <= callTimeout.toMillis(), "heartbeat: " + remainingMs);
        assertTrue(remainingMs.get(1) > callTimeout.toMillis(), "large request: " + remainingMs);
    }

    @Test
    void callToAPeerThatIsDownFailsUnavailable() {
        try (GrpcRaftTransport toMissingPeer = transport(Map.of("x", () -> channel("no-such-server")),
                CALL_TIMEOUT)) {
            CompletableFuture<RequestVoteResponse> call = toMissingPeer.requestVote("x",
                    RequestVoteRequest.newBuilder().setTerm(1).setCandidateId("a").build());

            assertEquals(Status.Code.UNAVAILABLE, failureCode(call));
        }
    }

    @Test
    void unknownPeerFailsAtOnce() {
        CompletableFuture<RequestVoteResponse> call = transport.requestVote("zz",
                RequestVoteRequest.newBuilder().setTerm(1).setCandidateId("a").build());

        ExecutionException e = assertThrows(ExecutionException.class, () -> await(call));
        assertInstanceOf(IllegalArgumentException.class, e.getCause());
    }

    @Test
    void peerThatKeepsFailingGetsANewChannelOnceReconnectAfterHasPassed() throws Exception {
        // As on Kubernetes after a pod is recreated: the first channel is stuck on an address
        // nobody listens on any more; a new channel would find the peer under its new address.
        List<ManagedChannel> made = new ArrayList<>();
        Supplier<ManagedChannel> factory = () -> {
            ManagedChannel channel = channel(made.isEmpty() ? "old-address" : nodeBServer);
            made.add(channel);
            return channel;
        };
        try (GrpcRaftTransport toRestartedPeer = transport(Map.of("b", factory), CALL_TIMEOUT)) {
            clockAt(0);
            assertEquals(Status.Code.UNAVAILABLE, failureCode(toRestartedPeer.requestVote("b", vote())));

            clockAt(999);
            assertEquals(Status.Code.UNAVAILABLE, failureCode(toRestartedPeer.requestVote("b", vote())));
            assertEquals(1, made.size(), "the channel is kept while the peer has failed for less than 1 s");

            clockAt(1000);
            assertTrue(await(toRestartedPeer.requestVote("b", vote())).getVoteGranted());
            assertEquals(2, made.size());
            assertTrue(made.get(0).isShutdown(), "the replaced channel is closed");

            clockAt(5000);
            assertTrue(await(toRestartedPeer.requestVote("b", vote())).getVoteGranted());
            assertEquals(2, made.size(), "a peer that answers keeps its channel");
        }
        assertTrue(made.get(1).isShutdown(), "close() closes the current channel");
    }

    @Test
    void anAnswerRestartsTheCountdown() throws Exception {
        AtomicBoolean down = new AtomicBoolean(true);
        String name = InProcessServerBuilder.generateName();
        servers.add(InProcessServerBuilder.forName(name).addService(new RaftGrpc.RaftImplBase() {
            @Override
            public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responses) {
                if (down.get()) {
                    responses.onError(Status.UNAVAILABLE.asRuntimeException());
                } else {
                    responses.onNext(RequestVoteResponse.newBuilder().setTerm(1).build());
                    responses.onCompleted();
                }
            }
        }).build().start());
        List<ManagedChannel> made = new ArrayList<>();
        Supplier<ManagedChannel> factory = () -> {
            ManagedChannel channel = channel(name);
            made.add(channel);
            return channel;
        };
        try (GrpcRaftTransport flaky = transport(Map.of("x", factory), CALL_TIMEOUT)) {
            clockAt(0);
            assertEquals(Status.Code.UNAVAILABLE, failureCode(flaky.requestVote("x", vote())));
            down.set(false);
            clockAt(500);
            await(flaky.requestVote("x", vote()));
            down.set(true);
            clockAt(1200);
            assertEquals(Status.Code.UNAVAILABLE, failureCode(flaky.requestVote("x", vote())));

            clockAt(1300);
            assertEquals(Status.Code.UNAVAILABLE, failureCode(flaky.requestVote("x", vote())));
            assertEquals(1, made.size(), "failing since 1200 ms, not since 0");

            clockAt(2200);
            assertEquals(Status.Code.UNAVAILABLE, failureCode(flaky.requestVote("x", vote())));
            assertEquals(2, made.size());
        }
    }

    @Test
    void otherErrorsDoNotReplaceTheChannel() throws Exception {
        String name = InProcessServerBuilder.generateName();
        servers.add(InProcessServerBuilder.forName(name).addService(new RaftGrpc.RaftImplBase() {
            @Override
            public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responses) {
                responses.onError(Status.INVALID_ARGUMENT.asRuntimeException()); // the peer is up
            }
        }).build().start());
        List<ManagedChannel> made = new ArrayList<>();
        Supplier<ManagedChannel> factory = () -> {
            ManagedChannel channel = channel(name);
            made.add(channel);
            return channel;
        };
        try (GrpcRaftTransport toPeer = transport(Map.of("x", factory), CALL_TIMEOUT)) {
            clockAt(0);
            assertEquals(Status.Code.INVALID_ARGUMENT, failureCode(toPeer.requestVote("x", vote())));
            clockAt(5000);
            assertEquals(Status.Code.INVALID_ARGUMENT, failureCode(toPeer.requestVote("x", vote())));
            assertEquals(1, made.size());
        }
    }

    @Test
    void reconnectAfterMustBePositive() {
        assertThrows(IllegalArgumentException.class,
                () -> new GrpcRaftTransport(Map.of(), CALL_TIMEOUT, Duration.ZERO, nanos::get));
    }
}
