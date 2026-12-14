package io.github.ncitakovic.raftkv.log;

import java.util.Objects;

/**
 * A command together with its position in the log and the term in which a leader created it.
 *
 * <p>Raft compares logs by (term, index): two entries with the same index and term hold the same
 * command, and so do all entries before them (Log Matching). Entries of the milestone-1 log
 * ({@link WriteAheadLog}) carry no term and are read with term 0.
 */
public record LogEntry(long index, long term, Command command) {

    public LogEntry {
        if (index < 1) {
            throw new IllegalArgumentException("Log indexes start at 1, got " + index);
        }
        if (term < 0) {
            throw new IllegalArgumentException("Term must not be negative, got " + term);
        }
        Objects.requireNonNull(command, "command");
    }
}
