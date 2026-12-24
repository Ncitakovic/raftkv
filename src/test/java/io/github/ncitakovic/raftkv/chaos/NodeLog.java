package io.github.ncitakovic.raftkv.chaos;

import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * A node's Raft log as read from a copy of its file: the base (the last entry its snapshot covers,
 * 0 without one) and the entries after it.
 */
record NodeLog(long baseIndex, long baseTerm, List<LogEntry> entries) {

    NodeLog {
        entries = List.copyOf(entries);
    }

    static NodeLog read(Path copy) {
        try (RaftLog log = RaftLog.open(copy)) {
            List<LogEntry> entries = new ArrayList<>();
            for (long i = log.baseIndex() + 1; i <= log.lastIndex(); i++) {
                entries.add(log.entry(i));
            }
            return new NodeLog(log.baseIndex(), log.baseTerm(), entries);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    long lastIndex() {
        return baseIndex + entries.size();
    }

    /** The term at {@code index}: the base term at the base, an entry's term after it. */
    long termAt(long index) {
        if (index == baseIndex) {
            return baseTerm;
        }
        if (index <= baseIndex || index > lastIndex()) {
            throw new IllegalArgumentException("index " + index + " is not in " + this);
        }
        return entries.get((int) (index - baseIndex - 1)).term();
    }

    @Override
    public String toString() {
        return "base " + baseIndex + "@" + baseTerm + ", " + entries.size() + " entries, last "
                + (entries.isEmpty() ? "-" : entries.getLast());
    }
}
