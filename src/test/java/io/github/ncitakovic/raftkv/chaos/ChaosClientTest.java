package io.github.ncitakovic.raftkv.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.chaos.ChaosClient.Outcome;
import io.github.ncitakovic.raftkv.chaos.ChaosClient.Result;
import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker;
import io.github.ncitakovic.raftkv.history.Operation;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.Applied;
import io.github.ncitakovic.raftkv.raft.Cancellable;
import io.github.ncitakovic.raftkv.raft.LeaderNotReadyException;
import io.github.ncitakovic.raftkv.raft.NotLeaderException;
import io.github.ncitakovic.raftkv.raft.OutcomeUnknownException;
import io.github.ncitakovic.raftkv.raft.Scheduler;
import io.github.ncitakovic.raftkv.server.KeyValueService;
import io.github.ncitakovic.raftkv.store.KvStore;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link ChaosClient} against three in-process gRPC servers running the real {@link KeyValueService}
 * over a scripted store: each node can be told to act as the leader, a follower (with or without a
 * leader hint), a leader that lost a write ("outcome unknown"), a leader that is not ready, a node
 * that never answers, or be down altogether.
 */
class ChaosClientTest {

    private static final Duration DEADLINE = Duration.ofMillis(200);

    /** What a scripted node does with every request. */
    enum Mode { LEADER, FOLLOWER, OUTCOME_UNKNOWN, NOT_READY, SILENT }

    /** The replicated data, shared by every node, like a correct cluster: one register per key. */
    private final Map<String, byte[]> data = new HashMap<>();
    private final AtomicLong index = new AtomicLong();
    private final Map<String, ScriptedStore> stores = new LinkedHashMap<>();
    private final Map<String, Server> servers = new HashMap<>();
    private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();
    private final List<Long> pauses = new ArrayList<>();
    private final History history = ChaosClient.monotonicHistory();
    private final String prefix = InProcessServerBuilder.generateName();

    /** Never fires: the scripted store answers at once or never, and the client's deadline is shorter. */
    private static final Scheduler NO_TIMEOUTS = new Scheduler() {
        @Override
        public void execute(Runnable task) {
            task.run();
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            return () -> {};
        }

        @Override
        public long nowMillis() {
            return 0;
        }
    };

    private final class ScriptedStore implements KvStore {
        volatile Mode mode = Mode.FOLLOWER;
        volatile String hint; // the leader a follower names, or null

        @Override
        public CompletableFuture<Applied> write(Command command) {
            return switch (mode) {
                case LEADER -> {
                    synchronized (data) {
                        boolean existed = command.type() == Command.Type.PUT
                                ? data.put(command.key(), command.value()) != null
                                : data.remove(command.key()) != null;
                        yield CompletableFuture.completedFuture(new Applied(index.incrementAndGet(), existed));
                    }
                }
                case FOLLOWER -> CompletableFuture.failedFuture(new NotLeaderException("x", Optional.ofNullable(hint)));
                case OUTCOME_UNKNOWN -> CompletableFuture.failedFuture(new OutcomeUnknownException("stepped down"));
                case NOT_READY -> CompletableFuture.failedFuture(new LeaderNotReadyException("not ready"));
                case SILENT -> new CompletableFuture<>();
            };
        }

        @Override
        public CompletableFuture<Optional<byte[]>> read(String key) {
            return switch (mode) {
                case LEADER -> {
                    synchronized (data) {
                        yield CompletableFuture.completedFuture(Optional.ofNullable(data.get(key)));
                    }
                }
                case FOLLOWER -> CompletableFuture.failedFuture(new NotLeaderException("x", Optional.ofNullable(hint)));
                case OUTCOME_UNKNOWN, NOT_READY -> CompletableFuture.failedFuture(new LeaderNotReadyException("not ready"));
                case SILENT -> new CompletableFuture<>();
            };
        }
    }

    @BeforeEach
    void startNodes() throws IOException {
        for (String id : List.of("a", "b", "c")) {
            ScriptedStore store = new ScriptedStore();
            stores.put(id, store);
            servers.put(id, InProcessServerBuilder.forName(prefix + id)
                    .addService(new KeyValueService(store, NO_TIMEOUTS, Duration.ofSeconds(5)))
                    .build()
                    .start());
            channels.put(id, InProcessChannelBuilder.forName(prefix + id).build());
        }
    }

    @AfterEach
    void stopNodes() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        servers.values().forEach(Server::shutdownNow);
    }

    private ChaosClient client(String name) {
        return new ChaosClient(name, channels, history, DEADLINE, 5, Duration.ofMillis(50), pauses::add);
    }

    private void leaderIs(String leader, boolean followersKnowIt) {
        stores.forEach((id, store) -> {
            store.mode = id.equals(leader) ? Mode.LEADER : Mode.FOLLOWER;
            store.hint = followersKnowIt ? leader : null;
        });
    }

    private List<Operation.Outcome> outcomes() {
        return history.operations().stream().map(Operation::outcome).toList();
    }

    @Test
    void writesAndReadsAtTheLeader() {
        leaderIs("a", true);
        ChaosClient client = client("c1");

        Result put = client.put("k");
        Result get = client.get("k");

        assertEquals(new Result(Outcome.OK, "c1-0", 1), put);
        assertEquals(new Result(Outcome.OK, "c1-0", 1), get);
        assertEquals(List.of(Operation.Outcome.OK, Operation.Outcome.OK), outcomes());
        assertTrue(LinearizabilityChecker.check(history).linearizable());
    }

    @Test
    void readOfAMissingKeyIsAbsent() {
        leaderIs("a", true);
        Result get = client("c1").get("missing");
        assertEquals(Outcome.OK, get.outcome());
        assertNull(get.value());
        assertNull(history.operations().getFirst().value());
    }

    @Test
    void followsTheLeaderHint() {
        leaderIs("c", true);
        ChaosClient client = client("c1"); // starts at a

        Result put = client.put("k");

        assertEquals(Outcome.OK, put.outcome());
        assertEquals(2, put.attempts(), "a refused and named c; c accepted");
        assertEquals("c", client.target());
        // Every attempt is its own operation with its own value; the refused one certainly failed.
        List<Operation> ops = history.operations();
        assertEquals(List.of(Operation.Outcome.FAIL, Operation.Outcome.OK), outcomes());
        assertEquals(List.of("c1-0", "c1-1"), ops.stream().map(Operation::value).toList());
        assertEquals("c1-1", put.value());
    }

    @Test
    void withoutAHintTriesTheNextNode() {
        leaderIs("b", false);
        ChaosClient client = client("c1");

        assertEquals(Outcome.OK, client.get("k").outcome());
        assertEquals("b", client.target());
        assertEquals(List.of(Operation.Outcome.FAIL, Operation.Outcome.OK), outcomes());
    }

    @Test
    void hintNamingAnUnknownNodeIsIgnored() {
        leaderIs("b", true);
        stores.get("a").hint = "zz";
        ChaosClient client = client("c1");

        assertEquals(Outcome.OK, client.put("k").outcome());
        assertEquals("b", client.target());
    }

    @Test
    void writeWithAnUnknownOutcomeStaysOpenAndIsNotRetried() {
        leaderIs("a", true);
        stores.get("a").mode = Mode.OUTCOME_UNKNOWN;
        ChaosClient client = client("c1");

        Result put = client.put("k");

        assertEquals(new Result(Outcome.UNKNOWN, "c1-0", 1), put);
        assertEquals(List.of(Operation.Outcome.OPEN), outcomes());
        assertEquals("b", client.target(), "it moves on: the old leader may be gone");
    }

    @Test
    void readThatIsNotReadyIsRetriedAfterAPause() {
        leaderIs("b", true);
        stores.get("a").mode = Mode.NOT_READY; // a new leader that has not committed its NOOP yet
        ChaosClient client = client("c1");

        Result get = client.get("k");

        assertEquals(Outcome.OK, get.outcome());
        assertEquals(2, get.attempts());
        assertEquals(List.of(Operation.Outcome.OPEN, Operation.Outcome.OK), outcomes());
        assertEquals(List.of(50L), pauses);
    }

    @Test
    void attemptThatMissesItsDeadlineStaysOpen() {
        leaderIs("b", true);
        stores.get("a").mode = Mode.SILENT; // e.g. a paused container
        ChaosClient client = client("c1");

        Result put = client.put("k");

        assertEquals(Outcome.UNKNOWN, put.outcome());
        assertEquals(List.of(Operation.Outcome.OPEN), outcomes());
        assertEquals("b", client.target());
    }

    @Test
    void nodeThatIsDownLeavesTheAttemptOpen() {
        leaderIs("b", true);
        servers.get("a").shutdownNow(); // the container was killed
        ChaosClient client = client("c1");

        assertEquals(Outcome.UNKNOWN, client.put("k").outcome());
        assertEquals(List.of(Operation.Outcome.OPEN), outcomes());
        assertEquals("b", client.target());

        assertEquals(Outcome.OK, client.put("k").outcome(), "the next operation goes to b");
    }

    @Test
    void invalidRequestCertainlyFailedAndIsNotRetried() {
        leaderIs("a", true);
        ChaosClient client = client("c1");

        assertEquals(new Result(Outcome.FAILED, "c1-0", 1), client.put(""));
        assertEquals(Outcome.FAILED, client.get("").outcome());
        assertEquals(Outcome.FAILED, client.delete("").outcome());
        assertEquals(List.of(Operation.Outcome.FAIL, Operation.Outcome.FAIL, Operation.Outcome.FAIL), outcomes());
    }

    @Test
    void givesUpAfterMaxAttempts() {
        stores.values().forEach(store -> {
            store.mode = Mode.FOLLOWER; // no leader anywhere
            store.hint = null;
        });
        ChaosClient client = client("c1");

        assertEquals(new Result(Outcome.FAILED, "c1-4", 5), client.put("k"));
        assertEquals(Outcome.FAILED, client.get("k").outcome());
        assertEquals(10, history.operations().size());
        assertTrue(outcomes().stream().allMatch(o -> o == Operation.Outcome.FAIL));
    }

    @Test
    void pinnedClientStaysOnItsNode() {
        leaderIs("a", true);
        stores.get("b").mode = Mode.FOLLOWER;
        ChaosClient pinned = ChaosClient.pinned("p", "b", channels.get("b"), history, DEADLINE, pauses::add);

        assertEquals(new Result(Outcome.FAILED, null, 1), pinned.get("k"), "one attempt, refused");
        assertEquals("b", pinned.target(), "it ignores the hint");
        stores.get("b").mode = Mode.SILENT;
        assertEquals(Outcome.UNKNOWN, pinned.get("k").outcome());
        assertEquals("b", pinned.target(), "and stays after a timeout");
        stores.get("b").mode = Mode.LEADER;
        assertEquals(Outcome.OK, pinned.get("k").outcome());
        assertEquals(List.of(Operation.Outcome.FAIL, Operation.Outcome.OPEN, Operation.Outcome.OK), outcomes());
        assertTrue(pauses.isEmpty());
    }

    @Test
    void deleteAtTheLeader() {
        leaderIs("a", true);
        ChaosClient client = client("c1");
        client.put("k");

        assertEquals(Outcome.OK, client.delete("k").outcome());
        assertNull(client.get("k").value());
        assertTrue(LinearizabilityChecker.check(history).linearizable());
    }

    @Test
    void concurrentClientsShareOneLinearizableHistory() throws Exception {
        leaderIs("b", true);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> done = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                ChaosClient client = client("c" + i);
                done.add(pool.submit(() -> {
                    for (int n = 0; n < 50; n++) {
                        String key = "k" + (n % 3);
                        switch (n % 3) {
                            case 0 -> client.put(key);
                            case 1 -> client.get(key);
                            default -> client.delete(key);
                        }
                    }
                }));
            }
            for (Future<?> f : done) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
        assertTrue(LinearizabilityChecker.check(history).linearizable(), () -> LinearizabilityChecker.check(history).toString());
        assertTrue(history.operations().size() >= 200);
        // Report times come from the monotonic clock: a return is never before its call.
        assertTrue(history.operations().stream().allMatch(op -> op.returnTime() >= op.callTime()));
    }
}
