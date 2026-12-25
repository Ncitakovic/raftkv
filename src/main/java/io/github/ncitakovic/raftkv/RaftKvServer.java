package io.github.ncitakovic.raftkv;

import io.github.ncitakovic.raftkv.log.DataDirLock;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.raft.ClusterConfig;
import io.github.ncitakovic.raftkv.raft.ExecutorScheduler;
import io.github.ncitakovic.raftkv.raft.PersistentState;
import io.github.ncitakovic.raftkv.raft.RaftConfig;
import io.github.ncitakovic.raftkv.raft.RaftNode;
import io.github.ncitakovic.raftkv.raft.SnapshotStore;
import io.github.ncitakovic.raftkv.server.GrpcRaftTransport;
import io.github.ncitakovic.raftkv.server.HealthReporter;
import io.github.ncitakovic.raftkv.server.KeyValueService;
import io.github.ncitakovic.raftkv.server.RaftService;
import io.github.ncitakovic.raftkv.store.KvStateMachine;
import io.github.ncitakovic.raftkv.store.RaftKvStore;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionService;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point. Configuration comes from environment variables so the same image runs locally,
 * in Docker Compose and in Kubernetes:
 *
 * <ul>
 *   <li>{@code RAFTKV_PORT}: client gRPC port (default 50051)
 *   <li>{@code RAFTKV_DATA_DIR}: directory for the Raft log and state (default ./data)
 *   <li>{@code RAFTKV_PEERS}: the other cluster members, e.g. {@code b=raftkv-b:50052,c=raftkv-c:50052}.
 *       Without it the node is a one-member Raft cluster.
 *   <li>{@code RAFTKV_NODE_ID}: this node's ID (required with {@code RAFTKV_PEERS})
 *   <li>{@code RAFTKV_RAFT_PORT}: node-to-node gRPC port (default 50052)
 *   <li>{@code RAFTKV_SNAPSHOT_THRESHOLD}: take a snapshot every this many applied entries and delete
 *       the log entries it covers (default 10 000; 0 = never)
 *   <li>{@code RAFTKV_GROUP_COMMIT}: {@code true} (default) or {@code false}; with it, a leader writes the
 *       proposals waiting for it with one fsync
 * </ul>
 *
 * <p>Every write goes through the Raft log and is acknowledged once a majority stores it; every read
 * goes through ReadIndex on the leader. A single node is the same code with a majority of one.
 */
public final class RaftKvServer {

    private static final Logger log = LoggerFactory.getLogger(RaftKvServer.class);

    /** Deadline of one node-to-node RPC; below the 150 ms minimum election timeout. */
    static final Duration RAFT_RPC_TIMEOUT = Duration.ofMillis(100);
    /** How long a client write may take to commit, or a read to be confirmed. */
    static final Duration CLIENT_TIMEOUT = Duration.ofSeconds(5);
    /** The milestone-1 log. It has no terms, so it cannot become the Raft log; it is kept, not read. */
    static final String MILESTONE_1_LOG = "raftkv.log";
    /** Snapshot every 10 000 applied entries unless {@code RAFTKV_SNAPSHOT_THRESHOLD} says otherwise. */
    static final String DEFAULT_SNAPSHOT_THRESHOLD = "10000";

    private final Server server;
    private final Optional<Server> raftServer; // node-to-node service; none for a single node
    private final HealthStatusManager health = new HealthStatusManager();
    private final HealthReporter healthReporter;
    private final RaftNode node;
    private final DataDirLock dataDirLock;
    private final RaftLog raftLog;
    private final ExecutorScheduler scheduler;
    private final ExecutorService snapshotWriter;
    private final GrpcRaftTransport transport;

    /** A server that never takes snapshots. */
    public RaftKvServer(int port, Path dataDir, ClusterConfig cluster) throws IOException {
        this(port, dataDir, cluster, 0);
    }

    /** @param snapshotThreshold see {@link RaftConfig#snapshotThreshold()}; 0 = never */
    public RaftKvServer(int port, Path dataDir, ClusterConfig cluster, long snapshotThreshold) throws IOException {
        this(port, dataDir, cluster, snapshotThreshold, true);
    }

    /** @param groupCommit see {@link RaftConfig#groupCommit()} */
    public RaftKvServer(int port, Path dataDir, ClusterConfig cluster, long snapshotThreshold, boolean groupCommit)
            throws IOException {
        warnAboutMilestoneOneLog(dataDir);
        this.dataDirLock = DataDirLock.acquire(dataDir); // before anything in it is read or written
        PersistentState state;
        try {
            state = PersistentState.open(dataDir);
            this.raftLog = RaftLog.open(dataDir.resolve("raft-log"));
        } catch (IOException | RuntimeException e) {
            dataDirLock.close();
            throw e;
        }
        this.scheduler = ExecutorScheduler.singleThread("raft-" + cluster.nodeId());
        this.snapshotWriter = Executors.newSingleThreadExecutor(task -> {
            Thread thread = new Thread(task, "snapshot-" + cluster.nodeId());
            thread.setDaemon(true);
            return thread;
        });
        this.transport = GrpcRaftTransport.connect(cluster.peers(), RAFT_RPC_TIMEOUT);
        KvStateMachine stateMachine = new KvStateMachine();
        this.node = new RaftNode(cluster.nodeId(), cluster.peers().keySet(), state, raftLog, stateMachine,
                transport, scheduler, new SplittableRandom(), RaftConfig.defaults().withSnapshotThreshold(snapshotThreshold)
                        .withGroupCommit(groupCommit),
                SnapshotStore.inDirectory(dataDir), snapshotWriter);
        this.healthReporter = new HealthReporter(health);
        node.setStatusListener(healthReporter);
        this.server = ServerBuilder.forPort(port)
                .addService(new KeyValueService(new RaftKvStore(node, stateMachine), scheduler, CLIENT_TIMEOUT))
                .addService(health.getHealthService())
                .addService(ProtoReflectionService.newInstance())
                .build();
        this.raftServer = cluster.singleNode()
                ? Optional.empty()
                : Optional.of(ServerBuilder.forPort(cluster.raftPort()).addService(new RaftService(node)).build());
    }

    /**
     * Logs a warning if the milestone-1 log is in {@code dataDir}. It is neither read nor deleted, so
     * its data can still be recovered by hand.
     *
     * @return true if it is there
     */
    static boolean warnAboutMilestoneOneLog(Path dataDir) {
        Path old = dataDir.resolve(MILESTONE_1_LOG);
        if (!Files.exists(old)) {
            return false;
        }
        log.warn("Found the milestone-1 log {}. It is ignored: data now lives in the Raft log (raft-log). "
                + "The file is left in place.", old);
        return true;
    }

    public void start() throws IOException {
        if (raftServer.isPresent()) {
            raftServer.get().start();
            log.info("Raft service listening on port {}", raftServer.get().getPort());
        }
        node.start();
        server.start();
        healthReporter.serverStarted();
        log.info("RaftKV listening on port {} (Raft log: {} entries)", server.getPort(), raftLog.lastIndex());
    }

    /** The client port actually bound (useful with port 0). */
    public int port() {
        return server.getPort();
    }

    public void stop() throws InterruptedException, IOException {
        health.enterTerminalState();
        server.shutdown();
        raftServer.ifPresent(Server::shutdown);
        node.stop();
        if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
            server.shutdownNow();
        }
        if (raftServer.isPresent()) {
            raftServer.get().awaitTermination(5, TimeUnit.SECONDS);
        }
        // A snapshot being written is finished, so its file is complete; the log is compacted to it
        // on the next start.
        snapshotWriter.shutdown();
        if (!snapshotWriter.awaitTermination(30, TimeUnit.SECONDS)) {
            log.warn("Snapshot writer did not finish within 30 s");
        }
        scheduler.close();
        transport.close();
        raftLog.close();
        dataDirLock.close(); // last: from here on another node may use the directory
        log.info("RaftKV stopped");
    }

    public static void main(String[] args) throws Exception {
        disableDnsCaching();
        int port = Integer.parseInt(env("RAFTKV_PORT", "50051"));
        Path dataDir = Path.of(env("RAFTKV_DATA_DIR", "data"));
        ClusterConfig cluster = ClusterConfig.fromEnv(System::getenv);
        if (cluster.singleNode()) {
            log.info("RAFTKV_PEERS not set: node {} runs as a one-member Raft cluster", cluster.nodeId());
        } else {
            log.info("Starting node {} with peers {}", cluster.nodeId(), cluster.peers());
        }

        long snapshotThreshold = snapshotThreshold(env("RAFTKV_SNAPSHOT_THRESHOLD", DEFAULT_SNAPSHOT_THRESHOLD));
        boolean groupCommit = flag("RAFTKV_GROUP_COMMIT", env("RAFTKV_GROUP_COMMIT", "true"));
        log.info("Snapshot threshold {}, group commit {}", snapshotThreshold, groupCommit ? "on" : "off");
        RaftKvServer node = new RaftKvServer(port, dataDir, cluster, snapshotThreshold, groupCommit);
        node.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                node.stop();
            } catch (Exception e) {
                log.error("Error during shutdown", e);
            }
        }, "shutdown"));
        node.server.awaitTermination();
    }

    /**
     * Peers are found by DNS name (e.g. {@code raftkv-b}), and in Docker or Kubernetes a restarted
     * peer may come back under a new address, or its name may not resolve while it is down. By
     * default the JVM remembers a failed lookup for 10 s, so the leader could not reach a restarted
     * peer for up to 10 s. The peer would then time out and start a needless election. With caching
     * off, every reconnect looks the name up again. Lookups happen only when a channel connects, so
     * this costs little. (gRPC's resolver keeps a 30 s cache of its own; a peer that stays
     * unreachable gets a new channel instead, see {@link GrpcRaftTransport}.)
     */
    private static void disableDnsCaching() {
        java.security.Security.setProperty("networkaddress.cache.ttl", "0");
        java.security.Security.setProperty("networkaddress.cache.negative.ttl", "0");
    }

    /** Parses {@code RAFTKV_SNAPSHOT_THRESHOLD}: a whole number, 0 or more. */
    static long snapshotThreshold(String value) {
        long threshold;
        try {
            threshold = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("RAFTKV_SNAPSHOT_THRESHOLD must be a whole number: " + value, e);
        }
        if (threshold < 0) {
            throw new IllegalArgumentException("RAFTKV_SNAPSHOT_THRESHOLD must not be negative: " + value);
        }
        return threshold;
    }

    /** Parses a {@code true} / {@code false} setting, refusing anything else. */
    static boolean flag(String name, String value) {
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException(name + " must be true or false: " + value);
        };
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
