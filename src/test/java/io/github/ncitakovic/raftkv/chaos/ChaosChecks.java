package io.github.ncitakovic.raftkv.chaos;

import static org.junit.jupiter.api.Assertions.fail;

import io.github.ncitakovic.raftkv.history.Operation;
import io.github.ncitakovic.raftkv.history.Operation.Kind;
import io.github.ncitakovic.raftkv.log.LogEntry;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * What the real-cluster tests ({@code DockerChaosIT}, {@code KubernetesIT}) share: the clients' loops,
 * the check that no acknowledged write is lost, and the one place that waits in real time.
 */
final class ChaosChecks {

    private ChaosChecks() {}

    /** The workload of one round: {@code keys} fresh keys, each with at most {@code attemptsPerKey}. */
    record Workload(String round, int keys, int attemptsPerKey, long thinkMs, long pinnedThinkMs,
            Map<String, AtomicInteger> attempts) {

        Workload(String round, int keys, int attemptsPerKey, long thinkMs, long pinnedThinkMs) {
            this(round, keys, attemptsPerKey, thinkMs, pinnedThinkMs, new HashMap<>());
            for (int k = 0; k < keys; k++) {
                attempts.put(key(k), new AtomicInteger());
            }
        }

        String key(int k) {
            return round + "-k" + k;
        }

        /** One client's loop: half reads, half writes, on keys that still have attempts left. */
        void work(ChaosClient client, Random random, AtomicBoolean stop) {
            while (!stop.get()) {
                String key = key(random.nextInt(keys));
                if (attempts.get(key).incrementAndGet() > attemptsPerKey) {
                    if (attempts.values().stream().allMatch(a -> a.get() > attemptsPerKey)) {
                        return;
                    }
                    continue;
                }
                ChaosClient.Result result = random.nextBoolean() ? client.get(key) : client.put(key);
                // A retried operation used more attempts than counted above; count them too.
                attempts.get(key).addAndGet(result.attempts() - 1);
                pause(thinkMs);
            }
        }

        /** A pinned reader's loop: a read of a random key every {@code pinnedThinkMs}. */
        void readPinned(ChaosClient client, Random random, AtomicBoolean stop) {
            while (!stop.get()) {
                client.get(key(random.nextInt(keys)));
                pause(pinnedThinkMs);
            }
        }
    }

    /**
     * Every acknowledged write is readable at the end: the final value of its key is that write, or a
     * write that may have taken effect after it (one not finished before it was called). No deletes
     * are used, so "absent" is allowed only if no write to the key was acknowledged.
     */
    static void assertAcknowledgedWritesReadable(List<Operation> ops, Map<String, String> finalValues) {
        Map<String, Operation> writeOf = new HashMap<>();
        for (Operation op : ops) {
            if (op.kind() == Kind.WRITE) {
                writeOf.put(op.value(), op);
            }
        }
        for (Operation acked : ops) {
            if (acked.kind() != Kind.WRITE || acked.outcome() != Operation.Outcome.OK) {
                continue;
            }
            String value = finalValues.get(acked.key());
            if (value == null) {
                fail("acknowledged write " + acked + " is lost: the final read of " + acked.key() + " is absent");
            }
            Operation last = writeOf.get(value);
            if (last.returnSeq() < acked.callSeq()) {
                fail("acknowledged write " + acked + " is lost: the final read returns " + last
                        + ", which finished before it was called");
            }
        }
    }

    /** When each acknowledged write returned (history time, ms), in order. */
    static List<Long> writeAcks(List<Operation> ops) {
        return ops.stream()
                .filter(op -> op.kind() == Kind.WRITE && op.outcome() == Operation.Outcome.OK)
                .map(Operation::returnTime)
                .sorted()
                .toList();
    }

    /** The longest stretch between two acknowledged writes, ms. */
    static long longestGap(List<Long> acks) {
        long longest = 0;
        for (int i = 1; i < acks.size(); i++) {
            longest = Math.max(longest, acks.get(i) - acks.get(i - 1));
        }
        return longest;
    }

    /** All real-time waiting of the real-cluster tests. */
    static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    /**
     * Whether the nodes' logs agree, each compacted up to its own snapshot: the same last index, the
     * same entries after the highest base, and at that base every node that still holds the entry has
     * the base's term. Empty if they agree, otherwise what differs.
     */
    static Optional<String> logsDisagree(Map<String, NodeLog> logs) {
        long last = logs.values().iterator().next().lastIndex();
        for (Map.Entry<String, NodeLog> e : logs.entrySet()) {
            if (e.getValue().lastIndex() != last) {
                return Optional.of("last indexes differ: " + logs);
            }
        }
        Map.Entry<String, NodeLog> highest = logs.entrySet().stream()
                .max(Map.Entry.comparingByValue(Comparator.comparingLong(NodeLog::baseIndex)))
                .orElseThrow();
        long base = highest.getValue().baseIndex();
        List<LogEntry> suffix = highest.getValue().entries();
        for (Map.Entry<String, NodeLog> e : logs.entrySet()) {
            NodeLog log = e.getValue();
            if (base > 0 && log.termAt(base) != highest.getValue().baseTerm()) {
                return Optional.of(e.getKey() + " has term " + log.termAt(base) + " at " + base + ", but "
                        + highest.getKey() + "'s snapshot ends there in term " + highest.getValue().baseTerm() + ": " + logs);
            }
            List<LogEntry> own = log.entries().subList((int) (base - log.baseIndex()), log.entries().size());
            if (!own.equals(suffix)) {
                return Optional.of("entries after " + base + " differ: " + logs);
            }
        }
        return Optional.empty();
    }
}
