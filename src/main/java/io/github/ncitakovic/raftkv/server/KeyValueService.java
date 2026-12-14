package io.github.ncitakovic.raftkv.server;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.DeleteRequest;
import io.github.ncitakovic.raftkv.api.v1.DeleteResponse;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.GetResponse;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.api.v1.PutResponse;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.Cancellable;
import io.github.ncitakovic.raftkv.raft.LeaderNotReadyException;
import io.github.ncitakovic.raftkv.raft.NotLeaderException;
import io.github.ncitakovic.raftkv.raft.OutcomeUnknownException;
import io.github.ncitakovic.raftkv.raft.Scheduler;
import io.github.ncitakovic.raftkv.store.KvStore;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * gRPC front end: validates requests, sends them through the replicated {@link KvStore}, and maps
 * the outcome to gRPC status codes (DESIGN §4.7):
 *
 * <table>
 *   <caption>Failures and their status codes</caption>
 *   <tr><th>Situation</th><th>Status</th><th>May the client retry?</th></tr>
 *   <tr><td>invalid key or value</td><td>{@code INVALID_ARGUMENT}</td><td>no</td></tr>
 *   <tr><td>this node is not the leader</td><td>{@code FAILED_PRECONDITION}, with trailer
 *       {@value #LEADER_ID_HEADER} when the leader is known</td><td>yes, at the leader: nothing was
 *       written</td></tr>
 *   <tr><td>a write's leader stepped down, or the write did not commit in time</td>
 *       <td>{@code UNAVAILABLE} "outcome unknown"</td><td>with care: the write may still be applied,
 *       and a retry may apply it twice</td></tr>
 *   <tr><td>a read could not be confirmed in time, or a new leader is not ready yet</td>
 *       <td>{@code UNAVAILABLE}</td><td>yes: reads change nothing</td></tr>
 * </table>
 */
public final class KeyValueService extends KeyValueGrpc.KeyValueImplBase {

    private static final Logger log = LoggerFactory.getLogger(KeyValueService.class);
    static final int MAX_KEY_BYTES = 1024;
    static final int MAX_VALUE_BYTES = 1024 * 1024;

    /** Trailer naming the current leader on a {@code FAILED_PRECONDITION} reply. */
    public static final String LEADER_ID_HEADER = "raftkv-leader-id";
    public static final Metadata.Key<String> LEADER_ID =
            Metadata.Key.of(LEADER_ID_HEADER, Metadata.ASCII_STRING_MARSHALLER);

    private final KvStore store;
    private final Scheduler scheduler;
    private final Duration timeout;

    /**
     * @param scheduler used only to time requests out
     * @param timeout how long a write may take to commit, or a read to be confirmed
     */
    public KeyValueService(KvStore store, Scheduler scheduler, Duration timeout) {
        this.store = Objects.requireNonNull(store, "store");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> responses) {
        try {
            validateKey(request.getKey());
            if (request.getValue().size() > MAX_VALUE_BYTES) {
                throw invalid("value exceeds " + MAX_VALUE_BYTES + " bytes");
            }
        } catch (StatusException e) {
            responses.onError(e);
            return;
        }
        Command command = Command.put(request.getKey(), request.getValue().toByteArray());
        reply(withTimeout(store.write(command)), responses, true,
                applied -> PutResponse.newBuilder().setIndex(applied.index()).build());
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> responses) {
        try {
            validateKey(request.getKey());
        } catch (StatusException e) {
            responses.onError(e);
            return;
        }
        reply(withTimeout(store.write(Command.delete(request.getKey()))), responses, true,
                applied -> DeleteResponse.newBuilder().setExisted(applied.existed()).setIndex(applied.index()).build());
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> responses) {
        try {
            validateKey(request.getKey());
        } catch (StatusException e) {
            responses.onError(e);
            return;
        }
        reply(withTimeout(store.read(request.getKey())), responses, false, value -> {
            GetResponse.Builder response = GetResponse.newBuilder().setFound(value.isPresent());
            value.ifPresent(v -> response.setValue(ByteString.copyFrom(v)));
            return response.build();
        });
    }

    private <T, R> void reply(CompletableFuture<T> outcome, StreamObserver<R> responses, boolean write,
            Function<T, R> toResponse) {
        outcome.whenComplete((value, error) -> {
            if (error == null) {
                responses.onNext(toResponse.apply(value));
                responses.onCompleted();
            } else {
                responses.onError(toStatus(error, write));
            }
        });
    }

    /** A copy of {@code future} that fails with {@link TimeoutException} if it takes longer than the timeout. */
    private <T> CompletableFuture<T> withTimeout(CompletableFuture<T> future) {
        CompletableFuture<T> result = new CompletableFuture<>();
        Cancellable timer = scheduler.schedule(timeout, () -> result.completeExceptionally(new TimeoutException()));
        future.whenComplete((value, error) -> {
            timer.cancel();
            if (error == null) {
                result.complete(value);
            } else {
                result.completeExceptionally(error);
            }
        });
        return result;
    }

    static StatusException toStatus(Throwable error, boolean write) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof NotLeaderException notLeader) {
            Metadata trailers = new Metadata();
            notLeader.leaderId().ifPresent(id -> trailers.put(LEADER_ID, id));
            return Status.FAILED_PRECONDITION
                    .withDescription("not the leader" + notLeader.leaderId().map(id -> "; the leader is " + id).orElse(""))
                    .asException(trailers);
        }
        if (cause instanceof OutcomeUnknownException) {
            return Status.UNAVAILABLE.withDescription("outcome unknown: the leader changed before the write was"
                    + " committed; it may still be applied").asException();
        }
        if (cause instanceof TimeoutException) {
            return Status.UNAVAILABLE.withDescription(write
                    ? "outcome unknown: the write was not committed in time; it may still be applied"
                    : "the read could not be confirmed in time; retry").asException();
        }
        if (cause instanceof LeaderNotReadyException) {
            return Status.UNAVAILABLE.withDescription("the leader is not ready to serve reads yet; retry").asException();
        }
        if (cause instanceof IllegalStateException) {
            return Status.UNAVAILABLE.withDescription("this node is not running").asException();
        }
        // Do not leak internals to clients; log the details server-side.
        log.error("Unexpected failure", cause);
        return Status.INTERNAL.withDescription("internal error").asException();
    }

    private static void validateKey(String key) throws StatusException {
        if (key.isEmpty()) {
            throw invalid("key must not be empty");
        }
        if (key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
            throw invalid("key exceeds " + MAX_KEY_BYTES + " bytes");
        }
    }

    private static StatusException invalid(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asException();
    }
}
