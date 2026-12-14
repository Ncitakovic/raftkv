package io.github.ncitakovic.raftkv;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.DeleteRequest;
import io.github.ncitakovic.raftkv.api.v1.GetRequest;
import io.github.ncitakovic.raftkv.api.v1.GetResponse;
import io.github.ncitakovic.raftkv.api.v1.KeyValueGrpc;
import io.github.ncitakovic.raftkv.api.v1.PutRequest;
import io.github.ncitakovic.raftkv.raft.ClusterConfig;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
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
