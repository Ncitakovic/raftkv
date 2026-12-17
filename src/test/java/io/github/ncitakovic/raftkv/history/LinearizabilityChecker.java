package io.github.ncitakovic.raftkv.history;

import io.github.ncitakovic.raftkv.history.Operation.Kind;
import io.github.ncitakovic.raftkv.history.Operation.Outcome;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Checks that a {@link History} of reads, writes and deletes is linearizable: that there is one
 * order of the operations in which every operation takes effect at a single instant between its call
 * and its return, and every read returns the value of the last write before it (Herlihy and Wing).
 *
 * <p><b>Per key.</b> Linearizability is compositional (local): a history is linearizable exactly if
 * the sub-history of every object is. Each key is an independent register, so every key is searched
 * on its own, which keeps the search small. At most {@value #MAX_OPERATIONS_PER_KEY} operations per
 * key are accepted (failed operations and open reads, which constrain nothing, are not counted); a
 * test must spread a longer run over more keys.
 *
 * <p><b>Search</b> (Wing and Gong, with the memoization of Lowe and Knossos). Depth-first: the next
 * operation to take effect must be one whose call came before every return still pending; a read
 * must return the current value. Every (set of operations done, current value) configuration is
 * explored at most once. If the search goes past {@value #MAX_CONFIGURATIONS_PER_KEY} configurations,
 * the check fails with an exception rather than running for hours: an unchecked history is never
 * reported as linearizable.
 *
 * <p><b>Outcomes.</b> {@link Outcome#FAIL} operations certainly had no effect and are left out.
 * {@link Outcome#OPEN} writes may take effect at any point after their call, or never: they have no
 * return, so they never hold another operation back, and the search may end without them. Treating
 * them as failed would reject correct histories (a read that saw such a write); treating them as
 * successful would force them to take effect and reject correct histories too, or hide a real
 * violation behind them. An open write whose value no read returned is dropped up front: placing it
 * can only change the value to one nobody reads. Open reads returned nothing and are dropped.
 */
public final class LinearizabilityChecker {

    /** Most operations per key that the search accepts. */
    public static final int MAX_OPERATIONS_PER_KEY = 100;
    /** Most search configurations per key before the check gives up. */
    public static final long MAX_CONFIGURATIONS_PER_KEY = 5_000_000;

    private LinearizabilityChecker() {}

    /** The outcome of a check: linearizable, or the first key that is not, with an explanation. */
    public record Result(boolean linearizable, String key, String explanation) {
        static final Result LINEARIZABLE = new Result(true, null, "linearizable");

        @Override
        public String toString() {
            return linearizable ? "linearizable" : "NOT linearizable, key " + key + ":\n" + explanation;
        }
    }

    /**
     * @throws IllegalArgumentException if a key has more than {@value #MAX_OPERATIONS_PER_KEY} operations
     * @throws IllegalStateException if the search for one key exceeds its budget
     */
    public static Result check(History history) {
        return check(history.operations());
    }

    /** See {@link #check(History)}. */
    public static Result check(List<Operation> operations) {
        Map<String, List<Operation>> byKey = new TreeMap<>(
                operations.stream().collect(Collectors.groupingBy(Operation::key)));
        for (var e : byKey.entrySet()) {
            Result result = checkKey(e.getKey(), e.getValue());
            if (!result.linearizable()) {
                return result;
            }
        }
        return Result.LINEARIZABLE;
    }

    private static Result checkKey(String key, List<Operation> all) {
        Set<String> valuesRead = new HashSet<>();
        boolean absentRead = false;
        for (Operation op : all) {
            if (op.kind() == Kind.READ && op.outcome() == Outcome.OK) {
                if (op.value() == null) {
                    absentRead = true;
                } else {
                    valuesRead.add(op.value());
                }
            }
        }
        List<Operation> ops = new ArrayList<>();
        for (Operation op : all) {
            boolean keep = switch (op.outcome()) {
                case FAIL -> false;
                case OK -> true;
                case OPEN -> op.kind() == Kind.WRITE ? valuesRead.contains(op.value())
                        : op.kind() == Kind.DELETE && absentRead;
            };
            if (keep) {
                ops.add(op);
            }
        }
        if (ops.size() > MAX_OPERATIONS_PER_KEY) {
            throw new IllegalArgumentException("Key " + key + " has " + ops.size() + " operations to check; at most "
                    + MAX_OPERATIONS_PER_KEY + " are supported: spread the run over more keys");
        }
        ops.sort(Comparator.comparingLong(Operation::callSeq));
        Search search = new Search(key, ops);
        if (search.run()) {
            return Result.LINEARIZABLE;
        }
        return new Result(false, key, search.explain());
    }

    /** The search for one key. */
    private static final class Search {
        private final String key;
        private final List<Operation> ops;
        private final int required; // operations that must take effect: all but the open ones
        private final Set<Configuration> seen = new HashSet<>();
        // For the report: the longest order found in which every operation so far is valid.
        private List<Integer> longest = List.of();

        private record Configuration(BitSet done, String value) {}

        Search(String key, List<Operation> ops) {
            this.key = key;
            this.ops = ops;
            this.required = (int) ops.stream().filter(op -> op.outcome() != Outcome.OPEN).count();
        }

        boolean run() {
            return extend(new BitSet(ops.size()), null, 0, new ArrayList<>());
        }

        /**
         * @param done operations that have taken effect, in the order {@code order}
         * @param value the register's value after them ({@code null}: absent)
         * @param requiredDone how many of {@code done} are not open
         */
        private boolean extend(BitSet done, String value, int requiredDone, List<Integer> order) {
            if (requiredDone == required) {
                return true;
            }
            if (order.size() > longest.size()) {
                longest = List.copyOf(order);
            }
            // An operation can go next only if it was called before every pending operation returned.
            long earliestReturn = Long.MAX_VALUE;
            for (int i = done.nextClearBit(0); i < ops.size(); i = done.nextClearBit(i + 1)) {
                earliestReturn = Math.min(earliestReturn, ops.get(i).returnSeq());
            }
            for (int i = done.nextClearBit(0); i < ops.size(); i = done.nextClearBit(i + 1)) {
                Operation op = ops.get(i);
                if (op.callSeq() > earliestReturn) {
                    break; // ops are sorted by call: none of the rest can go next either
                }
                String next;
                switch (op.kind()) {
                    case READ -> {
                        if (!Objects.equals(op.value(), value)) {
                            continue;
                        }
                        next = value;
                    }
                    case WRITE -> next = op.value();
                    case DELETE -> next = null;
                    default -> throw new IllegalStateException(op.kind().toString());
                }
                BitSet after = (BitSet) done.clone();
                after.set(i);
                if (!seen.add(new Configuration(after, next))) {
                    continue;
                }
                if (seen.size() > MAX_CONFIGURATIONS_PER_KEY) {
                    throw new IllegalStateException("Linearizability search for key " + key + " exceeded "
                            + MAX_CONFIGURATIONS_PER_KEY + " configurations (" + ops.size() + " operations)");
                }
                order.add(i);
                if (extend(after, next, requiredDone + (op.outcome() == Outcome.OPEN ? 0 : 1), order)) {
                    return true;
                }
                order.removeLast();
            }
            return false;
        }

        String explain() {
            StringBuilder sb = new StringBuilder();
            sb.append("Longest valid order found (").append(longest.size()).append(" of ").append(ops.size())
                    .append(" operations):\n");
            for (int i : longest) {
                sb.append("  ").append(ops.get(i)).append('\n');
            }
            Set<Integer> placed = new HashSet<>(longest);
            sb.append("None of these can follow it:\n");
            for (int i = 0; i < ops.size(); i++) {
                if (!placed.contains(i)) {
                    sb.append("  ").append(ops.get(i)).append('\n');
                }
            }
            return sb.toString();
        }
    }
}
