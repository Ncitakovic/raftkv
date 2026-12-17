package io.github.ncitakovic.raftkv.history;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.history.History.Call;
import io.github.ncitakovic.raftkv.history.LinearizabilityChecker.Result;
import io.github.ncitakovic.raftkv.history.Operation.Outcome;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LinearizabilityCheckerTest {

    private final History h = new History(() -> 0);

    private void assertLinearizable() {
        Result result = LinearizabilityChecker.check(h);
        assertTrue(result.linearizable(), result::toString);
    }

    private Result assertNotLinearizable(String key) {
        Result result = LinearizabilityChecker.check(h);
        assertFalse(result.linearizable(), "expected a violation on " + key + "; history: " + h.operations());
        assertEquals(key, result.key());
        return result;
    }

    private void write(String client, String key, String value) {
        h.ok(h.invokeWrite(client, key, value));
    }

    private void read(String client, String key, String value) {
        h.read(h.invokeRead(client, key), value);
    }

    // ---- sequential histories ----

    @Test
    void emptyHistoryIsLinearizable() {
        assertLinearizable();
    }

    @Test
    void readOfAnUnwrittenKeyReturnsAbsent() {
        read("c1", "x", null);
        assertLinearizable();
    }

    @Test
    void readReturnsTheLastWrite() {
        write("c1", "x", "1");
        write("c1", "x", "2");
        read("c2", "x", "2");
        assertLinearizable();
    }

    /** The hand-written non-linearizable example: a stale read, after the write was acknowledged. */
    @Test
    void staleReadAfterAnAcknowledgedWriteIsNotLinearizable() {
        write("c1", "x", "1");
        write("c1", "x", "2"); // acknowledged
        read("c2", "x", "1"); // called after that, still sees the old value: e.g. a deposed leader
        Result result = assertNotLinearizable("x");
        assertTrue(result.explanation().contains("read x -> 1"), result.explanation());
    }

    @Test
    void readOfAValueNobodyWroteIsNotLinearizable() {
        write("c1", "x", "1");
        read("c2", "x", "9");
        assertNotLinearizable("x");
    }

    @Test
    void readOfAbsentAfterAWriteIsNotLinearizable() {
        write("c1", "x", "1");
        read("c2", "x", null);
        assertNotLinearizable("x");
    }

    @Test
    void deleteMakesTheKeyAbsent() {
        write("c1", "x", "1");
        h.ok(h.invokeDelete("c1", "x"));
        read("c2", "x", null);
        assertLinearizable();

        read("c2", "x", "1");
        assertNotLinearizable("x");
    }

    // ---- concurrency ----

    @Test
    void readConcurrentWithAWriteMaySeeEitherValue() {
        write("c1", "x", "1");
        Call w = h.invokeWrite("c1", "x", "2");
        Call r1 = h.invokeRead("c2", "x");
        Call r2 = h.invokeRead("c3", "x");
        h.read(r1, "1");
        h.read(r2, "2");
        h.ok(w);
        assertLinearizable();
    }

    @Test
    void valuesMayNotGoBackwardsBetweenSequentialReads() {
        write("c1", "x", "1");
        Call w = h.invokeWrite("c1", "x", "2"); // concurrent with both reads
        read("c2", "x", "2");
        read("c3", "x", "1"); // called after the first read returned: the new value was already visible
        h.ok(w);
        assertNotLinearizable("x");
    }

    @Test
    void concurrentWritesMayTakeEffectInEitherOrder() {
        Call a = h.invokeWrite("c1", "x", "a");
        Call b = h.invokeWrite("c2", "x", "b");
        h.ok(b);
        h.ok(a);
        read("c3", "x", "b"); // b took effect after a, although it returned first
        assertLinearizable();
    }

    // ---- open operations ----

    @Test
    void openWriteMayTakeEffect() {
        write("c1", "x", "1");
        Call w = h.invokeWrite("c1", "x", "2");
        h.unknown(w); // e.g. UNAVAILABLE "outcome unknown"
        read("c2", "x", "2");
        assertLinearizable();
    }

    @Test
    void openWriteMayNeverTakeEffect() {
        write("c1", "x", "1");
        h.unknown(h.invokeWrite("c1", "x", "2"));
        read("c2", "x", "1");
        read("c2", "x", "1");
        assertLinearizable();
    }

    @Test
    void openWriteMayTakeEffectLongAfterItsClientGaveUp() {
        write("c1", "x", "1");
        h.unknown(h.invokeWrite("c1", "x", "2"));
        read("c2", "x", "1");
        write("c1", "x", "3");
        read("c2", "x", "3");
        read("c2", "x", "2"); // the old request was finally committed, after the write of 3
        assertLinearizable();
    }

    @Test
    void operationThatNeverCompletedIsOpen() {
        Call w = h.invokeWrite("c1", "x", "1"); // the run ended before a response
        read("c2", "x", "1");
        assertEquals(Outcome.OPEN, h.operations().get(w.id()).outcome());
        assertLinearizable();
    }

    @Test
    void openWriteCannotTakeEffectBeforeItWasCalled() {
        read("c2", "x", "2"); // returned before the write below was even called
        h.unknown(h.invokeWrite("c1", "x", "2"));
        assertNotLinearizable("x");
    }

    @Test
    void openWriteTakesEffectAtMostOnce() {
        write("c1", "x", "1");
        h.unknown(h.invokeWrite("c1", "x", "2"));
        read("c2", "x", "2");
        read("c2", "x", "1"); // 2 took effect over 1: nothing can bring 1 back
        assertNotLinearizable("x");
    }

    @Test
    void failedWriteHadNoEffect() {
        write("c1", "x", "1");
        h.fail(h.invokeWrite("c1", "x", "2")); // e.g. FAILED_PRECONDITION from a follower
        read("c2", "x", "1");
        assertLinearizable();

        read("c2", "x", "2");
        assertNotLinearizable("x");
    }

    @Test
    void openReadConstrainsNothing() {
        write("c1", "x", "1");
        h.unknown(h.invokeRead("c2", "x"));
        assertLinearizable();
    }

    // ---- keys are checked separately ----

    @Test
    void violationIsReportedForItsKeyOnly() {
        write("c1", "a", "a1");
        read("c2", "a", "a1");
        write("c1", "b", "b1");
        read("c2", "b", null);
        write("c1", "c", "c1");
        read("c2", "c", "c1");
        assertNotLinearizable("b");
    }

    @Test
    void tooManyOperationsOnOneKeyAreRefused() {
        for (int i = 0; i <= LinearizabilityChecker.MAX_OPERATIONS_PER_KEY; i++) {
            write("c1", "x", "v" + i);
        }
        assertThrows(IllegalArgumentException.class, () -> LinearizabilityChecker.check(h));
    }

    // ---- the history itself ----

    @Test
    void historyRefusesARepeatedWriteValue() {
        write("c1", "x", "1");
        assertThrows(IllegalArgumentException.class, () -> h.invokeWrite("c2", "y", "1"));
    }

    @Test
    void operationCompletesOnce() {
        Call w = h.invokeWrite("c1", "x", "1");
        h.ok(w);
        assertThrows(IllegalStateException.class, () -> h.unknown(w));
    }

    @Test
    void historyOrdersEventsAsRecorded() {
        Call w = h.invokeWrite("c1", "x", "1");
        Call r = h.invokeRead("c2", "x");
        h.ok(w);
        h.read(r, "1");
        List<Operation> ops = h.operations();
        assertEquals(List.of(0L, 1L), ops.stream().map(Operation::callSeq).toList());
        assertEquals(List.of(2L, 3L), ops.stream().map(Operation::returnSeq).toList());
        assertEquals("1", ops.get(1).value());
    }

    // ---- larger histories, within a time bound ----

    /** A client operation in flight in {@link #randomHistory}. */
    private static final class Pending {
        final String client;
        final Call call;
        final String key;
        final String value; // written; null for a read
        boolean tookEffect;
        String seen; // what a read saw when it took effect

        Pending(String client, Call call, String key, String value) {
            this.client = client;
            this.call = call;
            this.key = key;
            this.value = value;
        }
    }

    /**
     * Generates a linearizable history by construction: several clients; each operation takes effect
     * on a real register at a random moment between its call and its return. Some clients give up
     * (open) before or after their write took effect, and an abandoned write may take effect much
     * later, or never. With {@code injectStaleRead}, one read reports a value that is certainly stale.
     */
    private static History randomHistory(long seed, int keys, int opsPerKey, int clients, boolean injectStaleRead) {
        SplittableRandom random = new SplittableRandom(seed);
        History history = new History(() -> 0);
        Map<String, String> register = new HashMap<>();
        Map<String, Integer> issued = new HashMap<>();
        Map<String, Pending> busy = new HashMap<>(); // by client
        List<Pending> abandoned = new ArrayList<>(); // open writes that have not taken effect (yet)
        boolean staleInjected = false;
        int nextValue = 0;
        int remaining = keys * opsPerKey;
        while (remaining > 0 || !busy.isEmpty()) {
            String client = "c" + random.nextInt(clients);
            Pending p = busy.get(client);
            if (p == null) {
                String key = "k" + random.nextInt(keys);
                if (remaining == 0 || issued.getOrDefault(key, 0) >= opsPerKey) {
                    continue;
                }
                issued.merge(key, 1, Integer::sum);
                remaining--;
                if (random.nextBoolean()) {
                    String value = "v" + nextValue++;
                    busy.put(client, new Pending(client, history.invokeWrite(client, key, value), key, value));
                } else {
                    busy.put(client, new Pending(client, history.invokeRead(client, key), key, null));
                }
            } else if (!p.tookEffect) {
                if (p.value != null && random.nextInt(10) == 0) {
                    history.unknown(p.call); // gave up before it took effect: maybe later, maybe never
                    abandoned.add(p);
                    busy.remove(client);
                } else {
                    p.tookEffect = true;
                    if (p.value != null) {
                        register.put(p.key, p.value);
                    } else {
                        p.seen = register.get(p.key);
                    }
                }
            } else {
                if (p.value != null) {
                    if (random.nextInt(10) == 0) {
                        history.unknown(p.call); // took effect, but the client never learned it
                    } else {
                        history.ok(p.call);
                    }
                } else {
                    String seen = p.seen;
                    if (injectStaleRead && !staleInjected) {
                        String stale = certainlyStale(history.operations(), p);
                        if (stale != null) {
                            seen = stale;
                            staleInjected = true;
                        }
                    }
                    history.read(p.call, seen);
                }
                busy.remove(client);
            }
            if (!abandoned.isEmpty() && random.nextInt(20) == 0) {
                Pending late = abandoned.remove(random.nextInt(abandoned.size()));
                if (random.nextBoolean()) {
                    register.put(late.key, late.value); // committed after all, long after the client gave up
                }
            }
        }
        if (injectStaleRead && !staleInjected) {
            throw new IllegalStateException("seed " + seed + " made no stale read; pick another seed");
        }
        return history;
    }

    /**
     * For a read about to return: a value of its key that is certainly stale, or null. That is a value
     * written by a write that returned before another acknowledged write was called, which in turn
     * returned before this read was called.
     */
    private static String certainlyStale(List<Operation> ops, Pending read) {
        long readCall = ops.get(read.call.id()).callSeq();
        List<Operation> acked = ops.stream()
                .filter(op -> op.key().equals(read.key) && op.isWrite() && op.outcome() == Outcome.OK)
                .toList();
        for (Operation newer : acked) {
            if (newer.returnSeq() >= readCall) {
                continue;
            }
            for (Operation older : acked) {
                if (older.returnSeq() < newer.callSeq() && older.value() != null) {
                    return older.value();
                }
            }
        }
        return null;
    }

    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void largeLinearizableHistoryIsAcceptedQuickly(long seed) {
        History history = randomHistory(seed, 20, LinearizabilityChecker.MAX_OPERATIONS_PER_KEY, 5, false);
        Result result = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> LinearizabilityChecker.check(history));
        assertTrue(result.linearizable(), result::toString);
    }

    @ParameterizedTest(name = "seed {0}")
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void oneStaleReadInALargeHistoryIsFoundQuickly(long seed) {
        History history = randomHistory(seed, 20, LinearizabilityChecker.MAX_OPERATIONS_PER_KEY, 5, true);
        Result result = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> LinearizabilityChecker.check(history));
        assertFalse(result.linearizable(), "the injected stale read was missed");
    }
}
