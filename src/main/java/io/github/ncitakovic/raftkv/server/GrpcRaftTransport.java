package io.github.ncitakovic.raftkv.server;

import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotResponse;
import io.github.ncitakovic.raftkv.api.v1.RaftGrpc;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteRequest;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.raft.RaftNode;
import io.github.ncitakovic.raftkv.raft.RaftTransport;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link RaftTransport} over gRPC: one channel per peer, and a deadline on every call.
 *
 * <p><b>Why a deadline.</b> A peer that has crashed or is cut off may never answer. Without a
 * deadline the call would stay open forever. With one, it fails after {@code callTimeout}, which
 * {@link io.github.ncitakovic.raftkv.raft.RaftNode} treats as a lost message: the next heartbeat or
 * election round tries again. The timeout should be below the minimum election timeout.
 *
 * <p><b>Reconnecting quickly.</b> A restarted peer should get the leader's heartbeats as soon as
 * it is up again. Three things delay that:
 *
 * <ul>
 *   <li>A connection attempt to a stopped container's address does not fail at once: it hangs for
 *       seconds (no host answers). A new attempt starts only when that one gives up. In Docker this
 *       left a restarted node without heartbeats for about 5 s. So each attempt gives up after
 *       {@value #CONNECT_TIMEOUT_MS} ms.
 *   <li>After a failed connection, gRPC waits longer and longer (up to minutes) before trying
 *       again. So after every failed call ({@code UNAVAILABLE} or {@code DEADLINE_EXCEEDED}) the
 *       channel is told to retry at once.
 *   <li>On Kubernetes a recreated pod comes back under the same name with a <b>new IP address</b>,
 *       and while the old pod shuts down the name briefly does not resolve at all. gRPC does not
 *       always get over that: its resolver caches a name for 30 s, and on kind a channel kept
 *       failing with the old address's error for minutes after it had also connected to the new
 *       one (the subchannel for the old address kept reporting its failures). So a peer with no
 *       successful call for {@code reconnectAfter} gets a <b>new channel</b>: it looks the name up
 *       afresh and has no state left from the old address. This depends on nothing inside gRPC.
 * </ul>
 */
public final class GrpcRaftTransport implements RaftTransport, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GrpcRaftTransport.class);

    /** Longest wait for one TCP connection attempt; peers are on a local network. */
    static final int CONNECT_TIMEOUT_MS = 250;

    /** How long a peer may fail before its channel is replaced. */
    public static final Duration RECONNECT_AFTER = Duration.ofSeconds(1);
    /** Deadline of a call that carries much data: an InstallSnapshot chunk or a large AppendEntries. */
    public static final Duration LARGE_CALL_TIMEOUT = RaftNode.LARGE_REQUEST_TIMEOUT;

    private final Map<String, Peer> peers;
    private final Duration callTimeout;
    private final long reconnectAfterNanos;
    private final LongSupplier nanoTime;

    /**
     * @param channelFactories per peer ID, makes a new channel to it; called once at the start and
     *     again each time the channel is replaced. Channels are closed by {@link #close}.
     * @param callTimeout deadline of every call
     * @param reconnectAfter a peer with no successful call for this long gets a new channel
     * @param nanoTime monotonic clock in nanoseconds ({@code System::nanoTime} in production)
     */
    public GrpcRaftTransport(Map<String, Supplier<ManagedChannel>> channelFactories, Duration callTimeout,
            Duration reconnectAfter, LongSupplier nanoTime) {
        this.callTimeout = positive(callTimeout, "callTimeout");
        this.reconnectAfterNanos = positive(reconnectAfter, "reconnectAfter").toNanos();
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        Map<String, Peer> created = new LinkedHashMap<>();
        channelFactories.forEach((id, factory) -> created.put(id, new Peer(id, factory)));
        this.peers = Map.copyOf(created);
    }

    /** Opens a plaintext channel to each peer: ID → {@code host:port}. */
    public static GrpcRaftTransport connect(Map<String, String> peerAddresses, Duration callTimeout) {
        Map<String, Supplier<ManagedChannel>> factories = new LinkedHashMap<>();
        peerAddresses.forEach((id, address) ->
                factories.put(id, () -> NettyChannelBuilder.forTarget(address)
                        .usePlaintext()
                        .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MS)
                        .build()));
        return new GrpcRaftTransport(factories, callTimeout, RECONNECT_AFTER, System::nanoTime);
    }

    private static Duration positive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative() || value.isZero()) {
            throw new IllegalArgumentException(name + " must be positive: " + value);
        }
        return value;
    }

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(String peerId, RequestVoteRequest request) {
        return call(peerId, callTimeout, (stub, responses) -> stub.requestVote(request, responses));
    }

    /**
     * A request with large entries (a value may be 1 MiB) cannot arrive within a heartbeat's deadline
     * on a slow link, however often it is sent, so it gets {@link #LARGE_CALL_TIMEOUT}.
     */
    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(String peerId, AppendEntriesRequest request) {
        Duration timeout = RaftNode.isLarge(request) ? largeCallTimeout() : callTimeout;
        return call(peerId, timeout, (stub, responses) -> stub.appendEntries(request, responses));
    }

    /**
     * A chunk of up to 1 MiB may take longer than a heartbeat-sized call, so it gets
     * {@link #LARGE_CALL_TIMEOUT} or the normal deadline, whichever is longer.
     */
    @Override
    public CompletableFuture<InstallSnapshotResponse> installSnapshot(String peerId, InstallSnapshotRequest request) {
        return call(peerId, largeCallTimeout(), (stub, responses) -> stub.installSnapshot(request, responses));
    }

    private Duration largeCallTimeout() {
        return callTimeout.compareTo(LARGE_CALL_TIMEOUT) > 0 ? callTimeout : LARGE_CALL_TIMEOUT;
    }

    private <R> CompletableFuture<R> call(String peerId, Duration timeout,
            BiConsumer<RaftGrpc.RaftStub, StreamObserver<R>> rpc) {
        Peer peer = peers.get(peerId);
        if (peer == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unknown peer " + peerId));
        }
        ManagedChannel channel = peer.channel();
        CompletableFuture<R> result = new CompletableFuture<>();
        RaftGrpc.RaftStub stub = RaftGrpc.newStub(channel)
                .withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS);
        rpc.accept(stub, new StreamObserver<>() {
            @Override
            public void onNext(R response) {
                peer.succeeded();
                result.complete(response);
            }

            @Override
            public void onError(Throwable error) {
                Status.Code code = Status.fromThrowable(error).getCode();
                if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                    peer.failed();
                    channel.resetConnectBackoff();
                }
                result.completeExceptionally(error);
            }

            @Override
            public void onCompleted() {
                result.completeExceptionally(new IllegalStateException(peerId + " sent no response"));
            }
        });
        return result;
    }

    @Override
    public void close() {
        peers.values().forEach(Peer::close);
    }

    /** The channel to one peer, and since when calls to it have been failing. */
    private final class Peer {
        private static final long HEALTHY = Long.MIN_VALUE;

        private final String id;
        private final Supplier<ManagedChannel> factory;
        private ManagedChannel channel; // guarded by this
        private long failingSince = HEALTHY; // guarded by this; nanoTime of the first failure in a row
        private boolean closed; // guarded by this

        Peer(String id, Supplier<ManagedChannel> factory) {
            this.id = id;
            this.factory = Objects.requireNonNull(factory, "channel factory of " + id);
            this.channel = Objects.requireNonNull(factory.get(), "channel of " + id);
        }

        /** The channel for the next call: a new one if the peer has failed for too long. */
        synchronized ManagedChannel channel() {
            if (!closed && failingSince != HEALTHY) {
                long now = nanoTime.getAsLong();
                if (now - failingSince >= reconnectAfterNanos) {
                    log.debug("No answer from {} for {} ms: opening a new channel", id,
                            TimeUnit.NANOSECONDS.toMillis(now - failingSince));
                    channel.shutdownNow();
                    channel = Objects.requireNonNull(factory.get(), "channel of " + id);
                    failingSince = now; // still failing until a call succeeds
                }
            }
            return channel;
        }

        synchronized void failed() {
            if (failingSince == HEALTHY) {
                failingSince = nanoTime.getAsLong();
            }
        }

        synchronized void succeeded() {
            failingSince = HEALTHY;
        }

        synchronized void close() {
            closed = true;
            channel.shutdownNow();
        }
    }
}
