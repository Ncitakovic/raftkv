package io.github.ncitakovic.raftkv;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.DeleteRequest;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.GetResponse;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.log.Snapshot;
import io.github.ncitakovic.raftkv.log.SnapshotFile;
import io.github.ncitakovic.raftkv.raft.ClusterConfig;
import io.github.ncitakovic.raftkv.server.HealthReporter;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthCheckResponse.ServingStatus;
import io.grpc.health.v1.HealthGrpc;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The whole server as a one-member Raft cluster, over real gRPC on localhost: the same write and read
 * path as in a cluster, with a majority of one.
 */
class RaftKvServerTest {

    @TempDir
    Path dataDir;

    private static final ClusterConfig SINGLE = new ClusterConfig("node", 0, Map.of());

    @Test
    void singleNodeServesWritesAndReadsThroughRaft() throws Exception {
        RaftKvServer server = new RaftKvServer(0, dataDir, SINGLE);
        server.start();
        ManagedChannel channel = channel(server);
        try {
            KeyValueGrpc.KeyValueBlockingStub client = client(channel);
            // Index 1 is the leader's NOOP, so the first write is at index 2.
            assertEquals(2, client.put(put("user:1", "Nikola")).getIndex());
            GetResponse get = client.get(GetRequest.newBuilder().setKey("user:1").build());
            assertTrue(get.getFound());
            assertEquals("Nikola", get.getValue().toStringUtf8());

            assertTrue(client.delete(DeleteRequest.newBuilder().setKey("user:1").build()).getExisted());
            assertFalse(client.get(GetRequest.newBuilder().setKey("user:1").build()).getFound());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.stop();
        }
    }

    @Test
    void dataSurvivesARestartByReplayingTheRaftLog() throws Exception {
        RaftKvServer first = new RaftKvServer(0, dataDir, SINGLE);
        first.start();
        ManagedChannel channel = channel(first);
        try {
            client(channel).put(put("a", "1"));
            client(channel).put(put("a", "2"));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            first.stop();
        }

        RaftKvServer second = new RaftKvServer(0, dataDir, SINGLE);
        second.start();
        channel = channel(second);
        try {
            // The restarted node commits its new NOOP, and with it everything before it.
            GetResponse get = client(channel).get(GetRequest.newBuilder().setKey("a").build());
            assertEquals("2", get.getValue().toStringUtf8());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            second.stop();
        }
    }

    @Test
    void withSnapshotsTheDataSurvivesARestartFromSnapshotAndLog() throws Exception {
        RaftKvServer first = new RaftKvServer(0, dataDir, SINGLE, 5);
        first.start();
        ManagedChannel channel = channel(first);
        try {
            for (int i = 0; i < 23; i++) {
                client(channel).put(put("k" + i, "v" + i));
            }
            client(channel).put(put("k3", "changed"));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            first.stop(); // waits for a snapshot being written
        }
        Snapshot snapshot = SnapshotFile.load(dataDir).orElseThrow();
        assertTrue(snapshot.lastIncludedIndex() >= 5, snapshot.toString());

        RaftKvServer second = new RaftKvServer(0, dataDir, SINGLE, 5);
        second.start();
        channel = channel(second);
        try {
            for (int i = 0; i < 23; i++) {
                String expected = i == 3 ? "changed" : "v" + i;
                GetResponse get = client(channel).get(GetRequest.newBuilder().setKey("k" + i).build());
                assertEquals(expected, get.getValue().toStringUtf8(), "k" + i);
            }
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            second.stop();
        }
        try (RaftLog log = RaftLog.open(dataDir.resolve("raft-log"))) {
            assertTrue(log.baseIndex() >= snapshot.lastIncludedIndex(), "the log was compacted on restart at the latest");
        }
    }

    @Test
    void snapshotThresholdFromTheEnvironment() {
        assertEquals(0, RaftKvServer.snapshotThreshold("0"));
        assertEquals(10_000, RaftKvServer.snapshotThreshold(" 10000 "));
        assertThrows(IllegalArgumentException.class, () -> RaftKvServer.snapshotThreshold("-1"));
        assertThrows(IllegalArgumentException.class, () -> RaftKvServer.snapshotThreshold("lots"));
    }

    @Test
    void flagsAreTrueOrFalseAndNothingElse() {
        assertTrue(RaftKvServer.flag("X", "true"));
        assertFalse(RaftKvServer.flag("X", " FALSE "));
        assertThrows(IllegalArgumentException.class, () -> RaftKvServer.flag("X", "yes"));
    }

    @Test
    void milestoneOneLogIsReportedAndLeftUntouched() throws Exception {
        Path old = dataDir.resolve(RaftKvServer.MILESTONE_1_LOG);
        byte[] contents = "old records".getBytes(StandardCharsets.UTF_8);
        Files.write(old, contents);

        assertTrue(RaftKvServer.warnAboutMilestoneOneLog(dataDir));
        RaftKvServer server = new RaftKvServer(0, dataDir, SINGLE);
        server.start();
        server.stop();

        assertArrayEquals(contents, Files.readAllBytes(old));
        assertTrue(Files.exists(dataDir.resolve("raft-log")));
    }

    @Test
    void noWarningWithoutAMilestoneOneLog() {
        assertFalse(RaftKvServer.warnAboutMilestoneOneLog(dataDir));
    }

    @Test
    void singleNodeIsAliveAndReadyOnceItLeads() throws Exception {
        RaftKvServer server = new RaftKvServer(0, dataDir, SINGLE);
        server.start();
        ManagedChannel channel = channel(server);
        try {
            client(channel).put(put("k", "v")); // committed, so the node leads
            assertEquals(ServingStatus.SERVING, health(channel, HealthReporter.LIVENESS));
            assertEquals(ServingStatus.SERVING, health(channel, HealthReporter.READINESS));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.stop();
        }
    }

    @Test
    void clusterMemberWithoutReachablePeersIsAliveButNotReady() throws Exception {
        // Nothing listens on ports 1 and 2: this node can never win an election or hear a leader.
        ClusterConfig alone = new ClusterConfig("a", 0, Map.of("b", "localhost:1", "c", "localhost:2"));
        RaftKvServer server = new RaftKvServer(0, dataDir, alone);
        server.start();
        ManagedChannel channel = channel(server);
        try {
            assertEquals(ServingStatus.SERVING, health(channel, HealthReporter.LIVENESS));
            assertEquals(ServingStatus.NOT_SERVING, health(channel, HealthReporter.READINESS));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.stop();
        }
    }

    @Test
    void aSecondServerOnTheSameDataDirectoryIsRefusedUntilTheFirstStops() throws Exception {
        RaftKvServer first = new RaftKvServer(0, dataDir, SINGLE);
        first.start();
        try {
            IOException e = assertThrows(IOException.class, () -> new RaftKvServer(0, dataDir, SINGLE));
            assertTrue(e.getMessage().contains("in use"), e.getMessage());
        } finally {
            first.stop();
        }
        RaftKvServer second = new RaftKvServer(0, dataDir, SINGLE);
        second.start();
        second.stop();
    }

    @Test
    void aServerThatCannotOpenItsLogReleasesTheDataDirectory() throws Exception {
        Path log = dataDir.resolve("raft-log");
        Files.writeString(log, "this is not a Raft log, whatever its length");
        IOException e = assertThrows(IOException.class, () -> new RaftKvServer(0, dataDir, SINGLE));
        assertFalse(e.getMessage().contains("in use"), e.getMessage());
        Files.delete(log);
        RaftKvServer repaired = new RaftKvServer(0, dataDir, SINGLE);
        repaired.start();
        repaired.stop();
    }

    @Test
    void nodeThatCannotLoadItsSnapshotIsNotAlive() throws Exception {
        Files.writeString(dataDir.resolve("snapshot"), "not a snapshot");
        RaftKvServer server = new RaftKvServer(0, dataDir, SINGLE);
        server.start(); // the servers listen, but the node stops itself while it recovers
        ManagedChannel channel = channel(server);
        try {
            // Watch, not Check: the node may stop just before or just after the server is up.
            Iterator<HealthCheckResponse> liveness = HealthGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(10, TimeUnit.SECONDS)
                    .watch(HealthCheckRequest.newBuilder().setService(HealthReporter.LIVENESS).build());
            while (liveness.next().getStatus() != ServingStatus.NOT_SERVING) {
                // still alive: wait for the next change (the deadline ends the wait)
            }
            assertEquals(ServingStatus.NOT_SERVING, health(channel, HealthReporter.LIVENESS));
            assertEquals(ServingStatus.NOT_SERVING, health(channel, HealthReporter.READINESS));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.stop();
        }
    }

    private static ServingStatus health(ManagedChannel channel, String service) {
        return HealthGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                .check(HealthCheckRequest.newBuilder().setService(service).build())
                .getStatus();
    }

    private static ManagedChannel channel(RaftKvServer server) {
        return ManagedChannelBuilder.forAddress("localhost", server.port()).usePlaintext().build();
    }

    private static KeyValueGrpc.KeyValueBlockingStub client(ManagedChannel channel) {
        return KeyValueGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
    }

    private static PutRequest put(String key, String value) {
        return PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)).build();
    }
}
