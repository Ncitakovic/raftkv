package io.github.ncitakovic.raftkv.chaos;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.DeleteRequest;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.GetResponse;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.History.Call;
import io.github.ncitakovic.raftkv.server.KeyValueService;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

/**
 * A test client for the real gRPC API that records every attempt in a {@link History}, for the
 * Docker chaos tests (milestone 4, step 4). One client is one logical process: it does one
 * operation at a time; several clients, on several threads, share one history.
 *
 * <p><b>Where it sends.</b> To the node it believes leads. A {@code FAILED_PRECONDITION} names the
 * leader in the {@value KeyValueService#LEADER_ID_HEADER} trailer when the node knows it; the client
 * goes there next, otherwise to the next node in order. After an {@code UNAVAILABLE} or a missed
 * deadline it also moves on to the next node: the one it used may be down or cut off.
 *
 * <p><b>What it records</b>, one history operation per attempt:
 *
 * <ul>
 *   <li>certainly failed only for {@code FAILED_PRECONDITION} (a follower refused: nothing reached the
 *       Raft log) and {@code INVALID_ARGUMENT} (refused before Raft);
 *   <li>open for everything else: {@code UNAVAILABLE} of every kind, {@code DEADLINE_EXCEEDED},
 *       {@code INTERNAL}, a lost connection. Such a write may still be applied.
 * </ul>
 *
 * <p><b>Retries.</b> A refused attempt ({@code FAILED_PRECONDITION}) is retried at once at the next
 * node, for reads and writes alike, as a new operation (a write gets a new value). A read with an
 * unknown outcome is retried after a pause, since reads change nothing. A write with an unknown
 * outcome is <i>not</i> retried: the result says so, and the caller moves on. Every write attempt
 * writes a new unique value: {@code <client>-<n>}.
 *
 * <p>Pauses go through an injected {@code pause} (milliseconds), so unit tests need no real waiting.
 */
public final class ChaosClient {

    /** How an operation ended, after its retries. */
    public enum Outcome {
        /** Acknowledged (a write) or answered (a read). */
        OK,
        /** Certainly had no effect: refused on every attempt, or invalid. */
        FAILED,
        /** A write that may or may not have been applied, or a read that never got an answer. */
        UNKNOWN
    }

    /**
     * @param value for a successful read, what it returned ({@code null}: absent); for a write, the
     *     value of its last attempt
     */
    public record Result(Outcome outcome, String value, int attempts) {}

    private final String name;
    private final List<String> nodes;
    private final Map<String, KeyValueGrpc.KeyValueBlockingStub> stubs;
    private final History history;
    private final Duration deadline;
    private final int maxAttempts;
    private final Duration retryPause;
    private final LongConsumer pause;
    private final boolean followLeader;
    private String target;
    private long nextValue;

    /**
     * @param channels one channel per node ID; the client starts at the first and moves on in this
     *     map's iteration order (use a {@code LinkedHashMap}); not closed here
     * @param deadline per attempt; shorter than the server's own timeout, so the client gives up first
     * @param maxAttempts attempts per operation, including retries
     * @param pause waits the given number of milliseconds before a read is retried
     */
    public ChaosClient(String name, Map<String, ManagedChannel> channels, History history, Duration deadline,
            int maxAttempts, Duration retryPause, LongConsumer pause) {
        this(name, channels, history, deadline, maxAttempts, retryPause, pause, true);
    }

    /**
     * A client <i>pinned</i> to one node: it sends every attempt there, whatever the answer, like an
     * application that talks only to its local replica. A chaos test uses one per node to see what
     * each node answers, e.g. whether a leader that was cut off still serves reads.
     */
    public static ChaosClient pinned(String name, String node, ManagedChannel channel, History history,
            Duration deadline, LongConsumer pause) {
        return new ChaosClient(name, Map.of(node, channel), history, deadline, 1, Duration.ZERO, pause, false);
    }

    private ChaosClient(String name, Map<String, ManagedChannel> channels, History history, Duration deadline,
            int maxAttempts, Duration retryPause, LongConsumer pause, boolean followLeader) {
        this.name = Objects.requireNonNull(name, "name");
        this.nodes = List.copyOf(channels.keySet());
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("no nodes");
        }
        this.stubs = channels.entrySet().stream().collect(Collectors.toUnmodifiableMap(
                Map.Entry::getKey, e -> KeyValueGrpc.newBlockingStub(e.getValue())));
        this.history = Objects.requireNonNull(history, "history");
        this.deadline = Objects.requireNonNull(deadline, "deadline");
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }
        this.maxAttempts = maxAttempts;
        this.retryPause = Objects.requireNonNull(retryPause, "retryPause");
        this.pause = Objects.requireNonNull(pause, "pause");
        this.followLeader = followLeader;
        this.target = nodes.getFirst();
    }

    /**
     * A history for a real cluster: report times are milliseconds since this call on a monotonic clock
     * ({@link System#nanoTime}), which never jumps the way wall-clock time can. (The checker orders
     * operations by the history's own event sequence, not by these times.)
     */
    public static History monotonicHistory() {
        long start = System.nanoTime();
        return new History(() -> (System.nanoTime() - start) / 1_000_000);
    }

    /** The node the next attempt goes to. */
    public String target() {
        return target;
    }

    /** Writes a new unique value to {@code key}. */
    public Result put(String key) {
        String value = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            String attemptValue = name + "-" + nextValue++;
            value = attemptValue;
            Call call = history.invokeWrite(name, key, attemptValue);
            Status.Code code = attempt(call, () -> stub().put(PutRequest.newBuilder()
                    .setKey(key)
                    .setValue(ByteString.copyFrom(attemptValue, StandardCharsets.UTF_8))
                    .build()));
            if (code == Status.Code.OK) {
                return new Result(Outcome.OK, value, attempt);
            }
            if (code != Status.Code.FAILED_PRECONDITION) {
                return new Result(code == Status.Code.INVALID_ARGUMENT ? Outcome.FAILED : Outcome.UNKNOWN, value,
                        attempt);
            }
        }
        return new Result(Outcome.FAILED, value, maxAttempts);
    }

    /** Deletes {@code key}. */
    public Result delete(String key) {
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            Call call = history.invokeDelete(name, key);
            Status.Code code = attempt(call, () -> stub().delete(DeleteRequest.newBuilder().setKey(key).build()));
            if (code == Status.Code.OK) {
                return new Result(Outcome.OK, null, attempt);
            }
            if (code != Status.Code.FAILED_PRECONDITION) {
                return new Result(code == Status.Code.INVALID_ARGUMENT ? Outcome.FAILED : Outcome.UNKNOWN, null,
                        attempt);
            }
        }
        return new Result(Outcome.FAILED, null, maxAttempts);
    }

    /** Reads {@code key}; retried until it is answered or the attempts run out. */
    public Result get(String key) {
        boolean anyUnknown = false;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            Call call = history.invokeRead(name, key);
            GetResponse[] response = new GetResponse[1];
            Status.Code code = attempt(call, () -> {
                response[0] = stub().get(GetRequest.newBuilder().setKey(key).build());
                return response[0];
            });
            if (code == Status.Code.OK) {
                return new Result(Outcome.OK, decode(response[0]), attempt);
            }
            if (code == Status.Code.INVALID_ARGUMENT) {
                return new Result(Outcome.FAILED, null, attempt);
            }
            if (code != Status.Code.FAILED_PRECONDITION) {
                anyUnknown = true;
                if (attempt < maxAttempts) {
                    pause.accept(retryPause.toMillis());
                }
            }
        }
        return new Result(anyUnknown ? Outcome.UNKNOWN : Outcome.FAILED, null, maxAttempts);
    }

    private static String decode(GetResponse response) {
        return response.getFound() ? response.getValue().toString(StandardCharsets.UTF_8) : null;
    }

    private KeyValueGrpc.KeyValueBlockingStub stub() {
        return stubs.get(target).withDeadlineAfter(deadline.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Sends one attempt, records how it ended, and picks the node for the next attempt.
     *
     * @return the status code ({@code OK} on success)
     */
    private Status.Code attempt(Call call, RpcCall rpc) {
        try {
            Object response = rpc.send();
            if (response instanceof GetResponse get) {
                history.read(call, decode(get));
            } else {
                history.ok(call);
            }
            return Status.Code.OK;
        } catch (StatusRuntimeException e) {
            Status.Code code = e.getStatus().getCode();
            switch (code) {
                case FAILED_PRECONDITION -> {
                    history.fail(call); // a follower refused: nothing reached the log
                    if (followLeader) {
                        target = leaderHint(e.getTrailers()).filter(stubs::containsKey).orElseGet(this::nextNode);
                    }
                }
                case INVALID_ARGUMENT -> history.fail(call); // refused before Raft
                default -> {
                    history.unknown(call); // UNAVAILABLE, DEADLINE_EXCEEDED, INTERNAL, ...: may have happened
                    if (followLeader) {
                        target = nextNode();
                    }
                }
            }
            return code;
        }
    }

    private static Optional<String> leaderHint(Metadata trailers) {
        return trailers == null ? Optional.empty() : Optional.ofNullable(trailers.get(KeyValueService.LEADER_ID));
    }

    private String nextNode() {
        return nodes.get((nodes.indexOf(target) + 1) % nodes.size());
    }

    @FunctionalInterface
    private interface RpcCall {
        Object send();
    }
}
