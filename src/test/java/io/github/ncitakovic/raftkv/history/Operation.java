package io.github.ncitakovic.raftkv.history;

/**
 * One client operation on one key, as recorded in a {@link History}.
 *
 * <p>Order is given by {@code callSeq} and {@code returnSeq}: positions in one sequence of events
 * recorded by the history, so an operation whose return was recorded before another's call really
 * completed before that call was made. Times are only for reports.
 *
 * @param id unique within its history
 * @param value for a write: the value written; for a successful read: the value read ({@code null}
 *     = the key was absent); otherwise {@code null}
 * @param returnSeq {@link Long#MAX_VALUE} for an {@link Outcome#OPEN} operation: it may take effect
 *     at any point after its call, or never
 */
public record Operation(int id, String client, Kind kind, String key, String value, Outcome outcome,
        long callSeq, long returnSeq, long callTime, long returnTime) {

    public enum Kind {
        READ,
        WRITE,
        DELETE
    }

    public enum Outcome {
        /** Completed: a write took effect, a read returned {@code value}. */
        OK,
        /** Certainly had no effect (e.g. refused by a follower, or an invalid argument). */
        FAIL,
        /** Unknown ("outcome unknown", a timeout, or never completed): took effect once, or never. */
        OPEN
    }

    boolean isWrite() {
        return kind == Kind.WRITE || kind == Kind.DELETE;
    }

    @Override
    public String toString() {
        String what = switch (kind) {
            case READ -> "read " + key + (outcome == Outcome.OK ? " -> " + show(value) : "");
            case WRITE -> "write " + key + " = " + show(value);
            case DELETE -> "delete " + key;
        };
        String end = outcome == Outcome.OPEN ? "open" : Long.toString(returnSeq);
        String endTime = outcome == Outcome.OPEN ? "open" : Long.toString(returnTime);
        return "#" + id + " " + client + " " + what + " " + outcome + " [" + callSeq + ", " + end + "] (t "
                + callTime + ".." + endTime + ")";
    }

    private static String show(String value) {
        return value == null ? "(absent)" : value;
    }
}
