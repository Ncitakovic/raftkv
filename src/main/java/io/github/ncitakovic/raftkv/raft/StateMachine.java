package io.github.ncitakovic.raftkv.raft;

import io.github.ncitakovic.raftkv.log.LogEntry;

/**
 * What committed log entries are applied to. {@link RaftNode} calls {@link #apply} on its Raft
 * thread, in index order, exactly once per entry. The state machine starts empty and is rebuilt
 * from the latest snapshot ({@link #restore}) and then the log entries after it.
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

    /**
     * Captures the state as of the last applied entry, for a snapshot. Called on the Raft thread, so
     * it must be quick: copy what is needed, nothing more. The returned encoder may run later, on
     * another thread, while entries keep being applied; it must still encode the state of this call.
     */
    SnapshotEncoder snapshot();

    /**
     * Replaces the whole state with {@code data}, the encoding of a snapshot taken at
     * {@code lastIncludedIndex}; the next entry applied must be {@code lastIncludedIndex + 1}. Called
     * on the Raft thread. Readers on other threads see the old state or the new one, never a mix.
     *
     * @throws IllegalArgumentException if {@code data} is not a valid encoding; the state is unchanged
     */
    void restore(long lastIncludedIndex, byte[] data);

    /** Encodes a captured state; see {@link #snapshot()}. */
    @FunctionalInterface
    interface SnapshotEncoder {
        byte[] encode();
    }
}
