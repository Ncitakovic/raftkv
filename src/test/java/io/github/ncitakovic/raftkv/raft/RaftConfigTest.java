package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class RaftConfigTest {

    @Test
    void defaultsAreThoseOfTheRaftPaper() {
        RaftConfig config = RaftConfig.defaults();
        assertEquals(Duration.ofMillis(150), config.electionTimeoutMin());
        assertEquals(Duration.ofMillis(300), config.electionTimeoutMax());
        assertEquals(Duration.ofMillis(50), config.heartbeatInterval());
        assertEquals(0, config.snapshotThreshold(), "no snapshots unless asked for");
    }

    @Test
    void snapshotThresholdCanBeSetButNotNegative() {
        RaftConfig config = RaftConfig.defaults().withSnapshotThreshold(100);
        assertEquals(100, config.snapshotThreshold());
        assertEquals(RaftConfig.defaults().heartbeatInterval(), config.heartbeatInterval());
        assertThrows(IllegalArgumentException.class, () -> RaftConfig.defaults().withSnapshotThreshold(-1));
    }

    @Test
    void snapshotChunksAreOneMebibyteUnlessSetAndNeverEmpty() {
        assertEquals(1024 * 1024, RaftConfig.defaults().snapshotChunkBytes());
        RaftConfig config = RaftConfig.defaults().withSnapshotThreshold(7).withSnapshotChunkBytes(16);
        assertEquals(16, config.snapshotChunkBytes());
        assertEquals(7, config.snapshotThreshold());
        assertEquals(16, config.withSnapshotThreshold(9).snapshotChunkBytes());
        assertThrows(IllegalArgumentException.class, () -> RaftConfig.defaults().withSnapshotChunkBytes(0));
    }

    @Test
    void rejectsTimingsThatWouldCauseNeedlessElections() {
        Duration ms50 = Duration.ofMillis(50);
        Duration ms150 = Duration.ofMillis(150);
        Duration ms300 = Duration.ofMillis(300);
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(ms300, ms150, ms50), "min above max");
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(ms150, ms150, ms50), "no random range");
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(ms150, ms300, ms150), "heartbeat too slow");
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(ms150, ms300, Duration.ZERO), "no heartbeat");
    }
}
