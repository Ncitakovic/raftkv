package io.github.ncitakovic.raftkv.raft;

/**
 * Told about a node's status as it changes. Called on the Raft thread, so it must be quick and must
 * not call back into the node.
 */
public interface StatusListener {

    /** The node's role, term or known leader changed; {@code status} is the new one. */
    void statusChanged(RaftStatus status);

    /** The node stopped: by {@link RaftNode#stop()}, or after an error it cannot recover from. */
    void stopped();

    /** A listener that ignores everything. */
    StatusListener NONE = new StatusListener() {
        @Override
        public void statusChanged(RaftStatus status) {}

        @Override
        public void stopped() {}
    };
}
