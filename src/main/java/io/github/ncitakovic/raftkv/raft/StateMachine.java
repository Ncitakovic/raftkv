package io.github.ncitakovic.raftkv.raft;

import io.github.ncitakovic.raftkv.log.LogEntry;

/**
 * What committed log entries are applied to. {@link RaftNode} calls {@link #apply} on its Raft
 * thread, in index order, exactly once per entry, starting from index 1 each time the node starts:
 * the state machine must start empty and is rebuilt from the log.
 */
public interface StateMachine {

    /**
     * Applies a committed entry. Must be deterministic: every node applies the same entries in the
     * same order and must end up in the same state.
     *
     * @return true if the command found its key already present (PUT: overwrote a value; DELETE:
     *     removed one); false otherwise, and always for NOOP
     */
    boolean apply(LogEntry entry);
}
