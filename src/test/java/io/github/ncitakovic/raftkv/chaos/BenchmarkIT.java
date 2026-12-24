package io.github.ncitakovic.raftkv.chaos;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.bench.BenchReport;
import io.github.ncitakovic.raftkv.bench.LeaderClient;
import io.github.ncitakovic.raftkv.bench.LoadRunner;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Benchmarks against real clusters in Docker (milestone 6, step 5); run by hand with
 * {@code ./mvnw verify -Pbench}, never on CI. For each cluster size and group commit on/off: a fresh
 * cluster, {@code bench.clients} closed-loop clients doing {@code Put}s of 100-byte values for a
 * warm-up and a measured period, then {@code Get}s of the written keys. Then failover on 3 nodes:
 * from {@code docker kill} of the leader to the first acknowledged write on another node,
 * {@code bench.failovers} times. Results go to {@code target/benchmarks/} and standard output.
 *
 * <p>Settings (system properties): {@code bench.nodes} (default {@code 1,3,5}), {@code bench.clients}
 * (16), {@code bench.warmupSeconds} (5), {@code bench.seconds} (20), {@code bench.failovers} (20).
 */
class BenchmarkIT {

    private static final Path JAR = Path.of("target", "raftkv.jar");
    private static final ByteString VALUE = ByteString.copyFrom(new byte[100]);
    private static final int KEYS_PER_CLIENT = 1000;
    private static final Duration DEADLINE = Duration.ofSeconds(2);
    /** Logged by a node when it becomes leader ({@code RaftNode.logRoleChange}). */
    private static final String NEW_LEADER = "became LEADER";

    private final int clients = Integer.getInteger("bench.clients", 16);
    private final Duration warmup = Duration.ofSeconds(Integer.getInteger("bench.warmupSeconds", 5));
    private final Duration measured = Duration.ofSeconds(Integer.getInteger("bench.seconds", 20));
    private final int failovers = Integer.getInteger("bench.failovers", 20);
    private final List<Integer> sizes = Arrays.stream(System.getProperty("bench.nodes", "1,3,5").split(","))
            .map(String::trim).map(Integer::parseInt).toList();

    @Test
    @Timeout(value = 2, unit = TimeUnit.HOURS) // the full run takes about 15 minutes
    void benchmark() throws Exception {
        BenchReport report = new BenchReport();
        for (int nodes : sizes) {
            for (boolean groupCommit : List.of(false, true)) {
                measure(report, nodes, groupCommit);
            }
        }
        if (failovers > 0) {
            measureFailover(report);
        }
        String text = "Clients " + clients + ", warm-up " + warmup.toSeconds() + " s, measured " + measured.toSeconds()
                + " s, values 100 bytes\n\n" + report.throughputTable() + "\nFailover (3 nodes, group commit on):\n\n"
                + report.failoverSummary();
        Path out = Path.of("target", "benchmarks",
                "results-" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + ".md");
        Files.createDirectories(out.getParent());
        Files.writeString(out, text);
        System.out.println("BenchmarkIT results (" + out + "):\n" + text);
    }

    private void measure(BenchReport report, int nodes, boolean groupCommit) throws Exception {
        try (DockerCluster cluster = start(nodes, groupCommit)) {
            Map<String, ManagedChannel> channels = cluster.channels();
            LeaderClient[] writers = clients(channels);
            long leaders = cluster.countInLogs(NEW_LEADER);
            LoadRunner.Result puts = LoadRunner.run(clients, warmup, measured,
                    (client, seq) -> writers[client].put(key(client, seq), VALUE), System::nanoTime);
            long putLeaders = cluster.countInLogs(NEW_LEADER) - leaders;
            report.add(new BenchReport.Row("Put", nodes, groupCommit, puts, putLeaders));
            LeaderClient[] readers = clients(channels);
            leaders = cluster.countInLogs(NEW_LEADER);
            LoadRunner.Result gets = LoadRunner.run(clients, warmup, measured,
                    (client, seq) -> readers[client].get(key(client, seq)), System::nanoTime);
            long getLeaders = cluster.countInLogs(NEW_LEADER) - leaders;
            report.add(new BenchReport.Row("Get", nodes, groupCommit, gets, getLeaders));
            System.out.println("BenchmarkIT: " + nodes + " nodes, group commit " + groupCommit + ": "
                    + Math.round(puts.perSecond()) + " puts/s, " + Math.round(gets.perSecond()) + " gets/s");
            if (puts.failed() + gets.failed() > 0) {
                System.out.println("BenchmarkIT: failed puts " + puts.failures() + ", failed gets " + gets.failures());
            }
            if (putLeaders + getLeaders > 0 || puts.failed() + gets.failed() > 0) {
                System.out.println(cluster.tailOfLogs(40)); // why a leader was lost, or what failed
            }
        }
    }

    /**
     * Kills the leader of a 3-node cluster and times the first acknowledged write on another node;
     * then restarts it and waits until the cluster is whole again, {@code failovers} times.
     */
    private void measureFailover(BenchReport report) throws Exception {
        try (DockerCluster cluster = start(3, true)) {
            for (int run = 0; run < failovers; run++) {
                String leader = awaitLeader(cluster, Duration.ofSeconds(30));
                List<String> survivors = cluster.ids().stream().filter(id -> !id.equals(leader)).toList();
                long killed = System.nanoTime();
                cluster.kill(leader);
                long acked = firstWrite(cluster, survivors, "failover-" + run, killed + TimeUnit.SECONDS.toNanos(30));
                report.addFailover(acked - killed);
                cluster.restart(leader);
                awaitWhole(cluster, leader, Duration.ofSeconds(60));
            }
        }
    }

    /** Tries the survivors in turn, with short deadlines, until one acknowledges a write. */
    private static long firstWrite(DockerCluster cluster, List<String> survivors, String key, long giveUpAt) {
        PutRequest request = PutRequest.newBuilder().setKey(key).setValue(VALUE).build();
        for (int i = 0; System.nanoTime() < giveUpAt; i++) {
            ManagedChannel channel = cluster.channels().get(survivors.get(i % survivors.size()));
            try {
                KeyValueGrpc.newBlockingStub(channel).withDeadlineAfter(300, TimeUnit.MILLISECONDS).put(request);
                return System.nanoTime();
            } catch (StatusRuntimeException e) {
                // no leader yet, or a follower: next one
            }
        }
        throw new AssertionError("no write acknowledged within 30 s of killing the leader\n" + cluster.tailOfLogs(30));
    }

    /** Waits until the restarted node answers clients, there is a leader, and a write gets through. */
    private static void awaitWhole(DockerCluster cluster, String restarted, Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        LeaderClient client = new LeaderClient(cluster.channels(), DEADLINE);
        while (System.nanoTime() < deadline) {
            if (cluster.reachableByClients(restarted) && cluster.leader().isPresent()) {
                try {
                    client.put("settle", VALUE);
                    ChaosChecks.pause(1_000); // let the restarted node catch up before the next kill
                    return;
                } catch (StatusRuntimeException e) {
                    // not yet
                }
            }
            ChaosChecks.pause(200);
        }
        throw new AssertionError("cluster not whole " + max + " after restarting " + restarted);
    }

    private DockerCluster start(int nodes, boolean groupCommit) {
        List<String> ids = List.of("a", "b", "c", "d", "e").subList(0, nodes);
        DockerCluster cluster = new DockerCluster(ids, JAR, Map.of("RAFTKV_GROUP_COMMIT", Boolean.toString(groupCommit)));
        cluster.start();
        awaitLeader(cluster, Duration.ofSeconds(60));
        return cluster;
    }

    private LeaderClient[] clients(Map<String, ManagedChannel> channels) {
        LeaderClient[] result = new LeaderClient[clients];
        for (int i = 0; i < clients; i++) {
            result[i] = new LeaderClient(channels, DEADLINE);
        }
        return result;
    }

    private static String key(int client, long seq) {
        return "bench-" + client + "-" + (seq % KEYS_PER_CLIENT);
    }

    private static String awaitLeader(DockerCluster cluster, Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        while (System.nanoTime() < deadline) {
            Optional<String> leader = cluster.leader();
            if (leader.isPresent()) {
                return leader.get();
            }
            ChaosChecks.pause(200);
        }
        throw new AssertionError("no leader after " + max + "\n" + cluster.tailOfLogs(30));
    }
}
