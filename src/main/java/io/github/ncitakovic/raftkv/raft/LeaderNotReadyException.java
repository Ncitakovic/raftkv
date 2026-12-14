package io.github.ncitakovic.raftkv.raft;

/**
 * A read reached a leader that has not yet committed an entry of its own term (its NOOP). Until then
 * it does not know the cluster's latest commit index, so it cannot serve a linearizable read (Raft
 * paper §8). Nothing happened; the client may retry, usually within milliseconds.
 */
public final class LeaderNotReadyException extends Exception {

    public LeaderNotReadyException(String message) {
        super(message);
    }
}
