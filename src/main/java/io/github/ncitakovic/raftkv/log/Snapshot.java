package io.github.ncitakovic.raftkv.log;

import java.util.Arrays;
import java.util.Objects;

/**
 * The state machine as of log index {@code lastIncludedIndex}: every entry up to and including it
 * is applied in {@code data}, and none after it. {@code lastIncludedTerm} is that entry's term, which
 * the log needs to keep checking {@code prev_log_term} after the entries themselves are deleted
 * (Raft paper §7).
 *
 * <p>{@code data} is the state machine's own encoding; this record does not look inside it.
 */
public record Snapshot(long lastIncludedIndex, long lastIncludedTerm, byte[] data) {

    public Snapshot {
        if (lastIncludedIndex < 0 || lastIncludedTerm < 0) {
            throw new IllegalArgumentException(
                    "Negative index or term: " + lastIncludedIndex + ", " + lastIncludedTerm);
        }
        if ((lastIncludedIndex == 0) != (lastIncludedTerm == 0)) {
            throw new IllegalArgumentException("Index " + lastIncludedIndex + " with term " + lastIncludedTerm
                    + ": only the empty prefix (index 0) has term 0");
        }
        data = Objects.requireNonNull(data, "data").clone();
    }

    @Override
    public byte[] data() {
        return data.clone();
    }

    /** A copy of {@code length} bytes of {@code data} from {@code offset}, without copying the rest. */
    public byte[] chunk(int offset, int length) {
        Objects.checkFromIndexSize(offset, length, data.length);
        return Arrays.copyOfRange(data, offset, offset + length);
    }

    /** Size of {@code data} in bytes, without copying it. */
    public int size() {
        return data.length;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Snapshot s
                && lastIncludedIndex == s.lastIncludedIndex
                && lastIncludedTerm == s.lastIncludedTerm
                && Arrays.equals(data, s.data);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lastIncludedIndex, lastIncludedTerm) * 31 + Arrays.hashCode(data);
    }

    @Override
    public String toString() {
        return "Snapshot[index " + lastIncludedIndex + ", term " + lastIncludedTerm + ", " + data.length + " bytes]";
    }
}
