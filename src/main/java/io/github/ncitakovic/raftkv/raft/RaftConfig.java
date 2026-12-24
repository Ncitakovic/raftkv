package io.github.ncitakovic.raftkv.raft;

import java.time.Duration;
import java.util.Objects;

/**
 * Timing of leader election, and when to take snapshots.
 *
 * @param electionTimeoutMin shortest election timeout; each timeout is drawn at random from
 *     {@code [min, max]} so that nodes rarely time out together and split the vote
 * @param electionTimeoutMax longest election timeout
 * @param heartbeatInterval how often a leader sends heartbeats; must be well below the minimum
 *     election timeout, or followers start elections while the leader is healthy
 * @param snapshotThreshold take a snapshot once this many entries have been applied since the last
 *     one; 0 = never
 * @param snapshotChunkBytes most snapshot bytes sent in one {@code InstallSnapshot} request
 * @param groupCommit a leader appends the proposals waiting on its Raft thread in one batch, with one
 *     fsync, instead of one fsync per proposal
 */
public record RaftConfig(Duration electionTimeoutMin, Duration electionTimeoutMax, Duration heartbeatInterval,
        long snapshotThreshold, int snapshotChunkBytes, boolean groupCommit) {

    /** 1 MiB: well under gRPC's default limit of 4 MiB per message. */
    public static final int DEFAULT_SNAPSHOT_CHUNK_BYTES = 1024 * 1024;

    /** No snapshots. */
    public RaftConfig(Duration electionTimeoutMin, Duration electionTimeoutMax, Duration heartbeatInterval) {
        this(electionTimeoutMin, electionTimeoutMax, heartbeatInterval, 0, DEFAULT_SNAPSHOT_CHUNK_BYTES, true);
    }

    public RaftConfig {
        Objects.requireNonNull(electionTimeoutMin, "electionTimeoutMin");
        Objects.requireNonNull(electionTimeoutMax, "electionTimeoutMax");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval");
        if (heartbeatInterval.isNegative() || heartbeatInterval.isZero()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive: " + heartbeatInterval);
        }
        if (electionTimeoutMin.compareTo(electionTimeoutMax) >= 0) {
            throw new IllegalArgumentException("electionTimeoutMin " + electionTimeoutMin
                    + " must be below electionTimeoutMax " + electionTimeoutMax);
        }
        if (heartbeatInterval.compareTo(electionTimeoutMin) >= 0) {
            throw new IllegalArgumentException("heartbeatInterval " + heartbeatInterval
                    + " must be below electionTimeoutMin " + electionTimeoutMin);
        }
        if (snapshotThreshold < 0) {
            throw new IllegalArgumentException("snapshotThreshold must not be negative: " + snapshotThreshold);
        }
        if (snapshotChunkBytes < 1) {
            throw new IllegalArgumentException("snapshotChunkBytes must be positive: " + snapshotChunkBytes);
        }
    }

    /** This configuration with snapshots every {@code threshold} applied entries (0 = never). */
    public RaftConfig withSnapshotThreshold(long threshold) {
        return new RaftConfig(electionTimeoutMin, electionTimeoutMax, heartbeatInterval, threshold, snapshotChunkBytes,
                groupCommit);
    }

    /** This configuration with snapshots sent in chunks of at most {@code bytes}. */
    public RaftConfig withSnapshotChunkBytes(int bytes) {
        return new RaftConfig(electionTimeoutMin, electionTimeoutMax, heartbeatInterval, snapshotThreshold, bytes,
                groupCommit);
    }

    /** This configuration with group commit on or off. */
    public RaftConfig withGroupCommit(boolean on) {
        return new RaftConfig(electionTimeoutMin, electionTimeoutMax, heartbeatInterval, snapshotThreshold,
                snapshotChunkBytes, on);
    }

    /**
     * 150–300 ms election timeouts and a 50 ms heartbeat, as suggested in the Raft paper; no snapshots;
     * group commit on.
     */
    public static RaftConfig defaults() {
        return new RaftConfig(Duration.ofMillis(150), Duration.ofMillis(300), Duration.ofMillis(50));
    }
}
