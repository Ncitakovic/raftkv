package io.github.ncitakovic.raftkv.history;

import io.github.ncitakovic.raftkv.history.Operation.Kind;
import io.github.ncitakovic.raftkv.history.Operation.Outcome;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * Records client operations for the {@link LinearizabilityChecker}. Thread-safe: concurrent clients
 * share one history.
 *
 * <p>A client calls {@link #invoke} <i>before</i> it sends a request and one of {@link #ok},
 * {@link #read}, {@link #fail} or {@link #unknown} <i>after</i> the response arrives. Every call
 * takes the next number of one sequence, so the recorded order is consistent with real time. An
 * operation that is never completed (the client gave up, or the run ended) counts as open.
 *
 * <p><b>Every write writes a unique value</b> (enforced here). A read then names exactly the write it
 * saw, and a write whose outcome is unknown can be told apart from every other.
 */
public final class History {

    private final LongSupplier clock;
    private final List<Call> calls = new ArrayList<>();
    private final Set<String> writtenValues = new HashSet<>();
    private long nextSeq;

    /** An operation in progress; completed through the history that issued it. */
    public static final class Call {
        private final int id;
        private final String client;
        private final Kind kind;
        private final String key;
        private final String written;
        private final long callSeq;
        private final long callTime;
        private Outcome outcome; // null = not completed yet
        private String readValue;
        private long returnSeq;
        private long returnTime;

        private Call(int id, String client, Kind kind, String key, String written, long callSeq, long callTime) {
            this.id = id;
            this.client = client;
            this.kind = kind;
            this.key = key;
            this.written = written;
            this.callSeq = callSeq;
            this.callTime = callTime;
        }

        /** The index of this operation in {@link History#operations()}. */
        public int id() {
            return id;
        }

        @Override
        public String toString() {
            return "#" + id + " " + client + " " + kind + " " + key;
        }
    }

    /** @param clock time for reports only (e.g. simulated or monotonic milliseconds) */
    public History(LongSupplier clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** The history's clock now, in the unit of the operations' report times. */
    public long now() {
        return clock.getAsLong();
    }

    public synchronized Call invokeRead(String client, String key) {
        return invoke(client, Kind.READ, key, null);
    }

    /** @param value must not have been written before in this history */
    public synchronized Call invokeWrite(String client, String key, String value) {
        Objects.requireNonNull(value, "value");
        if (!writtenValues.add(value)) {
            throw new IllegalArgumentException("Every write must write a unique value; " + value + " was written before");
        }
        return invoke(client, Kind.WRITE, key, value);
    }

    public synchronized Call invokeDelete(String client, String key) {
        return invoke(client, Kind.DELETE, key, null);
    }

    private Call invoke(String client, Kind kind, String key, String value) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(key, "key");
        Call call = new Call(calls.size(), client, kind, key, value, nextSeq++, clock.getAsLong());
        calls.add(call);
        return call;
    }

    /** A write or delete took effect. */
    public synchronized void ok(Call call) {
        if (call.kind == Kind.READ) {
            throw new IllegalArgumentException("A read completes with read(call, value): " + call);
        }
        complete(call, Outcome.OK, null);
    }

    /** A read returned {@code value} ({@code null}: the key was absent). */
    public synchronized void read(Call call, String value) {
        if (call.kind != Kind.READ) {
            throw new IllegalArgumentException("Not a read: " + call);
        }
        complete(call, Outcome.OK, value);
    }

    /** The operation certainly had no effect. Use {@link #unknown} whenever that is not certain. */
    public synchronized void fail(Call call) {
        complete(call, Outcome.FAIL, null);
    }

    /** The outcome is unknown: the operation may take effect at any point after its call, or never. */
    public synchronized void unknown(Call call) {
        complete(call, Outcome.OPEN, null);
    }

    private void complete(Call call, Outcome outcome, String readValue) {
        if (call.outcome != null) {
            throw new IllegalStateException(call + " already completed as " + call.outcome);
        }
        call.outcome = outcome;
        call.readValue = readValue;
        call.returnSeq = nextSeq++;
        call.returnTime = clock.getAsLong();
    }

    /** Every operation so far, in call order; those not completed yet are open. */
    public synchronized List<Operation> operations() {
        List<Operation> ops = new ArrayList<>(calls.size());
        for (Call c : calls) {
            Outcome outcome = c.outcome == null ? Outcome.OPEN : c.outcome;
            String value = c.kind == Kind.READ ? (outcome == Outcome.OK ? c.readValue : null) : c.written;
            boolean open = outcome == Outcome.OPEN;
            ops.add(new Operation(c.id, c.client, c.kind, c.key, value, outcome, c.callSeq,
                    open ? Long.MAX_VALUE : c.returnSeq, c.callTime, open ? Long.MAX_VALUE : c.returnTime));
        }
        return ops;
    }
}
