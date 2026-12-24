package io.github.ncitakovic.raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.DeleteRequest;
import io.github.ncitakovic.raftkv.api.v1.DeleteResponse;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.GetResponse;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.api.v1.PutResponse;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.Applied;
import io.github.ncitakovic.raftkv.raft.Cancellable;
import io.github.ncitakovic.raftkv.raft.LeaderNotReadyException;
import io.github.ncitakovic.raftkv.raft.NotLeaderException;
import io.github.ncitakovic.raftkv.raft.OutcomeUnknownException;
import io.github.ncitakovic.raftkv.raft.Scheduler;
import io.github.ncitakovic.raftkv.store.KvStore;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The client API alone, over in-process gRPC: request validation, and how each outcome of the
 * replicated store becomes a gRPC status (DESIGN §4.7). The store is a fake whose futures the test
 * completes; Raft itself is tested in the raft package, and end to end in {@code RaftKvServerTest}.
 */
class KeyValueServiceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final FakeStore store = new FakeStore();
    private final ManualTimers timers = new ManualTimers();
    private Server server;
    private ManagedChannel channel;
    private KeyValueGrpc.KeyValueFutureStub client;

    @BeforeEach
    void setUp() throws Exception {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(new KeyValueService(store, timers, TIMEOUT))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        client = KeyValueGrpc.newFutureStub(channel);
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    // ---- success ----

    @Test
    void putIsProposedAndAnsweredOnlyOnceApplied() throws Exception {
        Future<PutResponse> put = client.put(PutRequest.newBuilder()
                .setKey("user:1").setValue(ByteString.copyFromUtf8("Nikola")).build());

        assertEquals(Command.put("user:1", bytes("Nikola")), store.lastWrite);
        assertFalse(put.isDone(), "no answer before the write is committed and applied");

        store.writeResult.complete(new Applied(7, false));
        assertEquals(7, put.get().getIndex());
    }

    @Test
    void deleteReportsWhetherTheKeyExisted() throws Exception {
        Future<DeleteResponse> delete = client.delete(DeleteRequest.newBuilder().setKey("user:1").build());
        assertEquals(Command.delete("user:1"), store.lastWrite);

        store.writeResult.complete(new Applied(8, true));
        DeleteResponse response = delete.get();
        assertTrue(response.getExisted());
        assertEquals(8, response.getIndex());
    }

    @Test
    void getReturnsTheValueOrNotFound() throws Exception {
        Future<GetResponse> found = client.get(GetRequest.newBuilder().setKey("user:1").build());
        assertEquals("user:1", store.lastRead);
        store.readResult.complete(Optional.of(bytes("Nikola")));
        assertTrue(found.get().getFound());
        assertEquals("Nikola", found.get().getValue().toStringUtf8());

        store.readResult = new CompletableFuture<>();
        Future<GetResponse> missing = client.get(GetRequest.newBuilder().setKey("nope").build());
        store.readResult.complete(Optional.empty());
        assertFalse(missing.get().getFound());
        assertTrue(missing.get().getValue().isEmpty());
    }

    // ---- not the leader ----

    @Test
    void followerAnswersFailedPreconditionWithTheLeaderInTheTrailer() {
        Future<PutResponse> put = client.put(putRequest());
        store.writeResult.completeExceptionally(new NotLeaderException("b", Optional.of("a")));

        StatusRuntimeException e = failure(put);
        assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        assertEquals("a", e.getTrailers().get(KeyValueService.LEADER_ID));
    }

    @Test
    void followerThatKnowsNoLeaderSendsNoLeaderTrailer() {
        Future<GetResponse> get = client.get(GetRequest.newBuilder().setKey("k").build());
        store.readResult.completeExceptionally(new NotLeaderException("b", Optional.empty()));

        StatusRuntimeException e = failure(get);
        assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        assertNull(e.getTrailers().get(KeyValueService.LEADER_ID));
    }

    // ---- outcome unknown, not ready, timeouts ----

    @Test
    void writeWhoseLeaderSteppedDownIsUnavailableWithOutcomeUnknown() {
        Future<PutResponse> put = client.put(putRequest());
        store.writeResult.completeExceptionally(new OutcomeUnknownException("stepped down"));

        StatusRuntimeException e = failure(put);
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
        assertTrue(e.getStatus().getDescription().startsWith("outcome unknown"), e.getStatus().getDescription());
    }

    @Test
    void writeThatDoesNotCommitInTimeIsUnavailableWithOutcomeUnknown() {
        Future<PutResponse> put = client.put(putRequest());
        assertEquals(TIMEOUT, timers.lastDelay);

        timers.fire();

        StatusRuntimeException e = failure(put);
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
        assertTrue(e.getStatus().getDescription().startsWith("outcome unknown"), e.getStatus().getDescription());
    }

    @Test
    void readThatIsNotConfirmedInTimeIsUnavailable() {
        Future<GetResponse> get = client.get(GetRequest.newBuilder().setKey("k").build());
        timers.fire();

        StatusRuntimeException e = failure(get);
        assertEquals(Status.Code.UNAVAILABLE, e.getStatus().getCode());
        assertFalse(e.getStatus().getDescription().contains("outcome unknown"), "a read changes nothing");
    }

    @Test
    void readOnALeaderWithoutACommittedEntryOfItsTermIsUnavailable() {
        Future<GetResponse> get = client.get(GetRequest.newBuilder().setKey("k").build());
        store.readResult.completeExceptionally(new LeaderNotReadyException("NOOP not committed"));

        assertEquals(Status.Code.UNAVAILABLE, failure(get).getStatus().getCode());
    }

    @Test
    void answeredRequestCancelsItsTimer() throws Exception {
        Future<PutResponse> put = client.put(putRequest());
        store.writeResult.complete(new Applied(1, false));
        put.get();

        assertTrue(timers.cancelled);
    }

    @Test
    void unexpectedFailureIsInternalWithoutDetails() {
        Future<PutResponse> put = client.put(putRequest());
        store.writeResult.completeExceptionally(new RuntimeException("/data/raft-log: secret detail"));

        StatusRuntimeException e = failure(put);
        assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
        assertFalse(e.getStatus().getDescription().contains("secret"));
    }

    // ---- validation: rejected before reaching the store ----

    @Test
    void emptyKeyIsRejected() {
        StatusRuntimeException e = failure(client.put(PutRequest.newBuilder().setKey("").build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
        assertNull(store.lastWrite);
    }

    @Test
    void oversizedKeyIsRejected() {
        String key = "k".repeat(KeyValueService.MAX_KEY_BYTES + 1);
        StatusRuntimeException e = failure(client.get(GetRequest.newBuilder().setKey(key).build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
        assertNull(store.lastRead);
    }

    @Test
    void oversizedValueIsRejected() {
        ByteString value = ByteString.copyFrom(new byte[KeyValueService.MAX_VALUE_BYTES + 1]);
        StatusRuntimeException e = failure(client.put(PutRequest.newBuilder().setKey("k").setValue(value).build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
        assertNull(store.lastWrite);
    }

    @Test
    void keyAndValueExactlyAtTheLimitAreAccepted() {
        String key = "k".repeat(KeyValueService.MAX_KEY_BYTES);
        byte[] value = new byte[KeyValueService.MAX_VALUE_BYTES];
        client.put(PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFrom(value)).build());
        assertEquals(Command.put(key, value), store.lastWrite);
    }

    @Test
    void theKeyLimitCountsBytesNotCharacters() {
        String key = "š".repeat(KeyValueService.MAX_KEY_BYTES / 2 + 1); // 2 bytes each in UTF-8
        StatusRuntimeException e = failure(client.delete(DeleteRequest.newBuilder().setKey(key).build()));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
        assertNull(store.lastWrite);
    }

    // ---- helpers ----

    private static PutRequest putRequest() {
        return PutRequest.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("v")).build();
    }

    /** The call has already failed (everything here runs on the calling thread). */
    private static StatusRuntimeException failure(Future<?> call) {
        assertTrue(call.isDone(), "the call should have been answered");
        ExecutionException e = assertThrows(ExecutionException.class, call::get);
        return (StatusRuntimeException) e.getCause();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static final class FakeStore implements KvStore {
        Command lastWrite;
        String lastRead;
        CompletableFuture<Applied> writeResult = new CompletableFuture<>();
        CompletableFuture<Optional<byte[]>> readResult = new CompletableFuture<>();

        @Override
        public CompletableFuture<Applied> write(Command command) {
            lastWrite = command;
            return writeResult;
        }

        @Override
        public CompletableFuture<Optional<byte[]>> read(String key) {
            lastRead = key;
            return readResult;
        }
    }

    /** Timers that fire only when the test says so. */
    private static final class ManualTimers implements Scheduler {
        final List<Runnable> scheduled = new ArrayList<>();
        Duration lastDelay;
        boolean cancelled;

        @Override
        public void execute(Runnable task) {
            task.run();
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            lastDelay = delay;
            scheduled.add(task);
            return () -> cancelled = true;
        }

        @Override
        public long nowMillis() {
            return 0;
        }

        void fire() {
            List.copyOf(scheduled).forEach(Runnable::run);
            scheduled.clear();
        }
    }
}
