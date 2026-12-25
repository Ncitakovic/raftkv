package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.history.History;
import io.github.ncitakovic.raftkv.history.History.Call;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker.Result;
import io.github.ncitakovic.raftkv.history.Operation;
import io.github.ncitakovic.raftkv.history.Operation.Kind;
import io.github.ncitakovic.raftkv.history.Operation.Outcome;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.SimulatedCluster.Network;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.ToIntFunction;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Milestone 4, step 3: concurrent clients against a simulated cluster under random faults; every
 * run's client history must be linearizable ({@link LinearizabilityChecker}), on top of the
 * invariants {@link SimulatedCluster} checks after every step.
 *
 * <p><b>Run.</b> 3 nodes for even seeds, 5 for odd ones, on the hostile network. {@value #CLIENTS}
 * clients do reads, writes and deletes on {@value #KEYS} keys for {@value #WORKLOAD_MS} ms of
 * simulated time while a nemesis, every 300–1200 ms, crashes or restarts a node (at most a minority
 * down), cuts off the leader or a random minority (replacing the previous partition), replaces a
 * leader that does not notice it (old answers keep reaching it), or heals the network. Then
 * everything heals, every node restarts, and a final read of every key goes through the leader. Every fourth seed (a 3-node cluster) also
 * takes snapshots every 5–50 entries and sends them in chunks of 16–256 bytes (milestone 6), so
 * compaction and InstallSnapshot happen under the same faults.
 *
 * <p><b>Clients</b> behave like the real one: a client sends to the node it believes leads, follows
 * the leader hint of a refusal, and gives up after {@value #CLIENT_TIMEOUT_MS} ms. Every attempt is
 * a separate operation in the history, and every write attempt writes a new value. Only a refusal by
 * a follower ({@code FAILED_PRECONDITION}) counts as certainly failed; everything else, including a
 * timeout, leaves the operation open. One client only reads: a replaced leader that wrongly keeps
 * answering reads never makes it wait, so it stays there, while a client that writes times out and
 * moves on.
 *
 * <p><b>Seeds.</b> {@value #DEFAULT_SEEDS} in CI; more by hand with {@code -Dsim.seeds=N} (and
 * {@code -Dsim.firstSeed=S} to start elsewhere).
 */
class ClusterWorkloadTest {

    static final int DEFAULT_SEEDS = 200;
    static final int CLIENTS = 4;
    static final int KEYS = 8;
    /** Attempts per key; below the checker's limit even with the final read. */
    static final int ATTEMPTS_PER_KEY = 90;
    static final long WORKLOAD_MS = 6_000;
    static final long CLIENT_TIMEOUT_MS = 1_000;
    /**
     * Fewer successful client operations (reads + writes) in a run make it a "vacuous history". Over
     * the 200 CI seeds the spread was 111 / 384 / 521 (min / median / max), so 50 leaves room below the
     * worst seed while still failing a run that did almost nothing.
     */
    static final int MIN_SUCCESSFUL_OPS = 50;
    private static final long LIMIT_MS = 10_000;

    @TempDir
    Path dir;

    private SimulatedCluster cluster;
    private History history;
    private SplittableRandom random;
    private final Map<String, Integer> attempts = new HashMap<>();
    private int nextValue;
    private long workloadEnd;

    static LongStream seeds() {
        long first = Long.getLong("sim.firstSeed", 1);
        return LongStream.range(first, first + Integer.getInteger("sim.seeds", DEFAULT_SEEDS));
    }

    @AfterEach
    void close() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void clientHistoryUnderRandomFaultsIsLinearizable(long seed) {
        List<String> ids = seed % 2 == 0 ? List.of("a", "b", "c") : List.of("a", "b", "c", "d", "e");
        cluster = new SimulatedCluster(dir, ids, seed);
        if (seed % 4 == 0) {
            // A quarter of the seeds (3-node clusters) with snapshots every 5–50 entries, sent in small chunks.
            cluster.withSnapshots(5 + seed % 46, 16 + (int) (seed % 241));
        }
        cluster.network(Network.HOSTILE);
        random = new SplittableRandom(seed * 31 + 7);
        history = new History(cluster::now);
        cluster.startAll();

        workloadEnd = cluster.now() + WORKLOAD_MS;
        List<SimClient> clients = new ArrayList<>();
        for (int i = 0; i < CLIENTS; i++) {
            SimClient client = new SimClient("client-" + i, ids.get(random.nextInt(ids.size())), i == 0);
            clients.add(client);
            client.next();
        }
        Nemesis nemesis = new Nemesis(ids);
        while (cluster.now() < workloadEnd) {
            cluster.run(random.nextLong(300, 1_201));
            nemesis.strike();
        }

        // Quiet period: heal, restart, let the last operations finish or time out, then read everything.
        cluster.healAll();
        ids.stream().filter(id -> !cluster.isRunning(id)).forEach(cluster::start);
        cluster.run(CLIENT_TIMEOUT_MS + 100);
        assertTrue(clients.stream().allMatch(c -> c.done), "clients still busy: " + cluster.describe());
        finalReads(ids);

        RunStats stats = RunStats.of(seed, history.operations(), cluster);
        STATS.add(stats);
        Result result = LinearizabilityChecker.check(history);
        assertTrue(result.linearizable(), () -> "seed " + seed + ": " + result + "\nnemesis: " + nemesis.log
                + "\n" + cluster.describe());
        assertTrue(stats.successful() >= MIN_SUCCESSFUL_OPS, () -> "vacuous history: only " + stats.successful()
                + " successful operations, at least " + MIN_SUCCESSFUL_OPS + " needed; " + stats
                + "\nnemesis: " + nemesis.log + "\n" + cluster.describe());
    }

    /**
     * What one run's clients did (the final reads excluded): per reads and writes (deletes included),
     * how many succeeded, certainly failed (a follower's refusal), or stayed open.
     */
    record RunStats(long seed, int readsOk, int readsFailed, int readsOpen, int writesOk, int writesFailed,
            int writesOpen, int snapshotsRestoredOnStart, int snapshotsInstalled) {

        static RunStats of(long seed, List<Operation> ops, SimulatedCluster cluster) {
            int[] c = new int[6];
            for (Operation op : ops) {
                if (op.client().equals("final")) {
                    continue;
                }
                int base = op.kind() == Kind.READ ? 0 : 3;
                c[base + op.outcome().ordinal()]++; // OK, FAIL, OPEN
            }
            return new RunStats(seed, c[0], c[1], c[2], c[3], c[4], c[5], cluster.snapshotsRestoredOnStart(),
                    cluster.snapshotsInstalled());
        }

        int successful() {
            return readsOk + writesOk;
        }

        @Override
        public String toString() {
            return "seed " + seed + ": reads ok/failed/open " + readsOk + "/" + readsFailed + "/" + readsOpen
                    + ", writes ok/failed/open " + writesOk + "/" + writesFailed + "/" + writesOpen
                    + ", snapshots restored on start / installed " + snapshotsRestoredOnStart + "/" + snapshotsInstalled;
        }
    }

    private static final List<RunStats> STATS = Collections.synchronizedList(new ArrayList<>());

    @BeforeAll
    static void resetStats() {
        STATS.clear();
    }

    /** Prints the totals, the spread of successful operations per run, and the worst seed. */
    @AfterAll
    static void printStats() {
        if (STATS.isEmpty()) {
            return;
        }
        List<RunStats> runs = new ArrayList<>(STATS);
        runs.sort(Comparator.comparingInt(RunStats::successful));
        RunStats total = new RunStats(-1, sum(runs, RunStats::readsOk), sum(runs, RunStats::readsFailed),
                sum(runs, RunStats::readsOpen), sum(runs, RunStats::writesOk), sum(runs, RunStats::writesFailed),
                sum(runs, RunStats::writesOpen), sum(runs, RunStats::snapshotsRestoredOnStart),
                sum(runs, RunStats::snapshotsInstalled));
        long withInstall = runs.stream().filter(r -> r.snapshotsInstalled() > 0).count();
        System.out.println("ClusterWorkloadTest: " + runs.size() + " runs; total " + total.toString().substring(9)
                + "; successful operations per run min/median/max " + runs.getFirst().successful() + "/"
                + runs.get(runs.size() / 2).successful() + "/" + runs.getLast().successful()
                + "; worst " + runs.getFirst() + "; runs with an InstallSnapshot: " + withInstall);
    }

    private static int sum(List<RunStats> runs, ToIntFunction<RunStats> field) {
        return runs.stream().mapToInt(field).sum();
    }

    /** One read of every key through the leader, after everything healed; retried until it succeeds. */
    private void finalReads(List<String> ids) {
        for (int k = 0; k < KEYS; k++) {
            String key = "k" + k;
            while (true) {
                String leader = cluster.awaitStableLeader(ids, LIMIT_MS);
                Call call = history.invokeRead("final", key);
                CompletableFuture<Optional<byte[]>> result = cluster.store(leader).read(key);
                cluster.runUntil("final read of " + key, result::isDone, LIMIT_MS);
                if (failure(result) == null) {
                    history.read(call, decode(result.join()));
                    break;
                }
                history.unknown(call); // e.g. not ready yet (UNAVAILABLE): open; a read without a result constrains nothing
            }
        }
    }

    private static String decode(Optional<byte[]> value) {
        return value.map(v -> new String(v, StandardCharsets.UTF_8)).orElse(null);
    }

    private static Throwable failure(CompletableFuture<?> result) {
        try {
            result.join();
            return null;
        } catch (CompletionException e) {
            return e.getCause();
        }
    }

    /** A client: one operation at a time, a short pause between operations. */
    private final class SimClient {
        private final String name;
        private final boolean readsOnly;
        private String target;
        boolean done;

        SimClient(String name, String target, boolean readsOnly) {
            this.name = name;
            this.target = target;
            this.readsOnly = readsOnly;
        }

        void next() {
            List<String> open = new ArrayList<>();
            for (int k = 0; k < KEYS; k++) {
                if (attempts.getOrDefault("k" + k, 0) < ATTEMPTS_PER_KEY) {
                    open.add("k" + k);
                }
            }
            if (cluster.now() >= workloadEnd || open.isEmpty()) {
                done = true;
                return;
            }
            if (!cluster.isRunning(target)) {
                // Connection refused: nothing was sent. Try another node a little later.
                target = cluster.ids().get(random.nextInt(cluster.ids().size()));
                cluster.schedule(10, this::next);
                return;
            }
            String key = open.get(random.nextInt(open.size()));
            attempts.merge(key, 1, Integer::sum);
            int dice = readsOnly ? 0 : random.nextInt(10);
            Call call;
            CompletableFuture<?> result;
            if (dice < 5) {
                call = history.invokeRead(name, key);
                result = cluster.store(target).read(key);
            } else if (dice < 9) {
                String value = "v" + nextValue++;
                call = history.invokeWrite(name, key, value);
                result = cluster.propose(target, Command.put(key, value.getBytes(StandardCharsets.UTF_8)));
            } else {
                call = history.invokeDelete(name, key);
                result = cluster.propose(target, Command.delete(key));
            }
            boolean[] finished = new boolean[1];
            Cancellable timeout = cluster.schedule(CLIENT_TIMEOUT_MS, () -> {
                if (!finished[0]) {
                    finished[0] = true;
                    history.unknown(call); // gave up: it may still take effect
                    target = cluster.ids().get(random.nextInt(cluster.ids().size()));
                    pause();
                }
            });
            result.whenComplete((value, error) -> {
                if (finished[0]) {
                    return;
                }
                finished[0] = true;
                timeout.cancel();
                complete(call, value, error);
                pause();
            });
        }

        private void complete(Call call, Object value, Throwable error) {
            Throwable cause = error instanceof CompletionException ? error.getCause() : error;
            if (cause == null) {
                if (value instanceof Optional<?> read) {
                    @SuppressWarnings("unchecked")
                    Optional<byte[]> bytes = (Optional<byte[]>) read;
                    history.read(call, decode(bytes));
                } else {
                    history.ok(call);
                }
            } else if (cause instanceof NotLeaderException notLeader) {
                history.fail(call); // FAILED_PRECONDITION: never reached the log
                target = notLeader.leaderId().orElseGet(() -> cluster.ids().get(random.nextInt(cluster.ids().size())));
            } else {
                history.unknown(call); // UNAVAILABLE of any kind: may have been appended
                if (cause instanceof IllegalStateException) {
                    target = cluster.ids().get(random.nextInt(cluster.ids().size()));
                }
            }
        }

        private void pause() {
            cluster.schedule(random.nextLong(10, 61), this::next);
        }
    }

    /**
     * Random faults: at most a minority of nodes down at a time, and one partition at a time (a new
     * one replaces the previous one), so a majority is usually able to work again soon.
     */
    private final class Nemesis {
        private final List<String> ids;
        final List<String> log = new ArrayList<>();

        Nemesis(List<String> ids) {
            this.ids = ids;
        }

        void strike() {
            int minority = (ids.size() - 1) / 2;
            List<String> down = ids.stream().filter(id -> !cluster.isRunning(id)).toList();
            List<String> up = cluster.runningIds();
            switch (random.nextInt(6)) {
                case 0 -> {
                    if (down.size() < minority) {
                        String victim = up.get(random.nextInt(up.size()));
                        cluster.crash(victim);
                        note("crash " + victim);
                    }
                }
                case 1 -> {
                    if (!down.isEmpty()) {
                        String back = down.get(random.nextInt(down.size()));
                        cluster.start(back);
                        note("restart " + back);
                    }
                }
                case 2 -> {
                    leader(up).ifPresent(id -> {
                        cluster.healAll(); // a new partition replaces the previous one
                        cluster.isolate(id);
                        note("isolate leader " + id);
                    });
                }
                case 3 -> {
                    List<String> shuffled = new ArrayList<>(ids);
                    for (int i = shuffled.size() - 1; i > 0; i--) {
                        Collections.swap(shuffled, i, random.nextInt(i + 1));
                    }
                    List<String> side = shuffled.subList(0, 1 + random.nextInt(Math.max(1, minority)));
                    cluster.healAll(); // a new partition replaces the previous one
                    for (String a : side) {
                        for (String b : ids) {
                            if (!side.contains(b)) {
                                cluster.disconnect(a, b);
                            }
                        }
                    }
                    note("partition " + side);
                }
                case 4 -> leader(up).ifPresent(id -> replaceUnnoticed(id, down, minority));
                default -> {
                    cluster.healAll();
                    note("heal");
                }
            }
        }

        private Optional<String> leader(List<String> up) {
            return up.stream()
                    .filter(id -> cluster.status(id).role() == Role.LEADER)
                    .max((x, y) -> Long.compare(cluster.status(x).term(), cluster.status(y).term()));
        }

        /**
         * The others replace the leader while it still believes it leads. Check-quorum makes a leader that
         * is simply cut off step down after 300 ms, too soon for a stale read to be likely. Here the
         * answers of just enough followers for a majority take 1.5–2.5 s; the other followers keep the leader
         * in place meanwhile. Then no request passes between the leader and the others any more, but the
         * old answers keep arriving for as long as they were late.
         */
        private void replaceUnnoticed(String leader, List<String> down, int minority) {
            cluster.healAll(); // a new partition replaces the previous one
            down.forEach(cluster::start); // the leader needs the other followers until the cut
            List<String> followers = new ArrayList<>(ids);
            followers.remove(leader);
            Collections.rotate(followers, random.nextInt(followers.size()));
            List<String> slow = followers.subList(0, minority);
            long extraMs = random.nextLong(1_500, 2_501);
            slow.forEach(id -> cluster.slowResponses(id, leader, extraMs));
            note("answers of " + slow + " to leader " + leader + " take " + extraMs + " ms longer");
            cluster.run(extraMs);
            for (String other : followers) {
                cluster.blockRequests(leader, other);
                cluster.blockRequests(other, leader);
            }
            note("no more requests between " + leader + " and the others");
            cluster.run(extraMs);
        }

        private void note(String what) {
            log.add("t=" + cluster.now() + " " + what);
        }
    }
}
