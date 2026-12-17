package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.History.Call;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker.Result;
import io.github.ncitakovic.raftkv.history.Operation;
import io.github.ncitakovic.raftkv.history.Operation.Outcome;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.SimulatedCluster.Network;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A client history from the simulation, checked by the {@link LinearizabilityChecker}: writes and
 * reads around a leader that is cut off from the others. Reads go through the client API's own store
 * ({@link SimulatedCluster#store}), so this is what a client would see. Milestone 4, step 2; step 3
 * adds concurrent clients and random faults.
 */
class ClusterHistoryTest {

    private static final List<String> IDS = List.of("a", "b", "c");
    private static final String KEY = "x";
    private static final long LIMIT_MS = 5_000;
    private static final long CLIENT_TIMEOUT_MS = 1_000;

    @TempDir
    Path dir;

    private SimulatedCluster cluster;
    private History history;
    private int nextValue;

    static Stream<Arguments> runs() {
        return Stream.of(Network.CALM, Network.HOSTILE)
                .flatMap(network -> LongStream.rangeClosed(1, 50).mapToObj(seed -> Arguments.of(network, seed)));
    }

    @AfterEach
    void close() {
        if (cluster != null) {
            cluster.close();
        }
    }

    private static List<String> others(String id) {
        return IDS.stream().filter(other -> !other.equals(id)).toList();
    }

    @ParameterizedTest(name = "{0} network, seed {1}")
    @MethodSource("runs")
    void readsAroundACutOffLeaderAreLinearizable(Network network, long seed) {
        cluster = new SimulatedCluster(dir, IDS, seed);
        cluster.network(network);
        history = new History(cluster::now);
        cluster.startAll();

        String oldLeader = cluster.awaitStableLeader(LIMIT_MS);
        write(IDS);
        readFromEveryNode();

        // The old leader is cut off; it still believes it leads and has the old value applied.
        cluster.isolate(oldLeader);
        write(others(oldLeader));
        readFromEveryNode();

        cluster.healAll();
        write(IDS);
        readFromEveryNode();

        Result result = LinearizabilityChecker.check(history);
        assertTrue(result.linearizable(), () -> "seed " + seed + ": " + result + "\n" + cluster.describe());
        long readsOk = history.operations().stream()
                .filter(op -> op.kind() == Operation.Kind.READ && op.outcome() == Outcome.OK).count();
        assertTrue(readsOk >= 3, "too few reads succeeded to show anything: " + history.operations());
    }

    /** Writes a new value through the leader of {@code group}, retrying until one write is acknowledged. */
    private void write(List<String> group) {
        while (true) {
            String leader = cluster.awaitStableLeader(group, LIMIT_MS);
            String value = "v" + nextValue++;
            Call call = history.invokeWrite("writer", KEY, value);
            CompletableFuture<Applied> result =
                    cluster.propose(leader, Command.put(KEY, value.getBytes(StandardCharsets.UTF_8)));
            if (!await(result)) {
                history.unknown(call); // the client gave up: the write may still be committed
                continue;
            }
            Throwable error = failure(result);
            if (error == null) {
                history.ok(call);
                return;
            }
            if (error instanceof NotLeaderException) {
                history.fail(call); // FAILED_PRECONDITION from a follower: nothing was appended
            } else {
                history.unknown(call); // anything else a client sees as UNAVAILABLE: may have been appended
            }
        }
    }

    /** One read on every node, one after another, as different clients. */
    private void readFromEveryNode() {
        for (String id : IDS) {
            Call call = history.invokeRead("reader-" + id, KEY);
            CompletableFuture<Optional<byte[]>> result = cluster.store(id).read(KEY);
            if (!await(result)) {
                history.unknown(call);
            } else if (failure(result) == null) {
                history.read(call, result.join().map(v -> new String(v, StandardCharsets.UTF_8)).orElse(null));
            } else if (failure(result) instanceof NotLeaderException) {
                history.fail(call); // FAILED_PRECONDITION
            } else {
                history.unknown(call); // UNAVAILABLE of any kind; a read without a result constrains nothing
            }
        }
    }

    /** Runs the simulation until {@code result} completes or the client times out. */
    private boolean await(CompletableFuture<?> result) {
        long deadline = cluster.now() + CLIENT_TIMEOUT_MS;
        while (!result.isDone() && cluster.now() < deadline) {
            cluster.run(1);
        }
        return result.isDone();
    }

    private static Throwable failure(CompletableFuture<?> result) {
        try {
            result.join();
            return null;
        } catch (CompletionException e) {
            return e.getCause();
        }
    }
}
