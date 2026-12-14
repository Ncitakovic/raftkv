package io.github.ncitakovic.raftkv.raft;

import java.util.Objects;
import java.util.Optional;

/**
 * A command was proposed to a node that is not the leader. Nothing was written: the client may send
 * the same command to the leader.
 */
public final class NotLeaderException extends Exception {

    private final Optional<String> leaderId;

    public NotLeaderException(String nodeId, Optional<String> leaderId) {
        super("node " + nodeId + " is not the leader" + leaderId.map(id -> "; the leader is " + id).orElse(""));
        this.leaderId = Objects.requireNonNull(leaderId, "leaderId");
    }

    /** The current leader, if this node knows it. */
    public Optional<String> leaderId() {
        return leaderId;
    }
}
