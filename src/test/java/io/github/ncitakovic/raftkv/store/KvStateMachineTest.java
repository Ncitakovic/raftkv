package io.github.ncitakovic.raftkv.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.raft.StateMachine;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class KvStateMachineTest {

    @Test
    void putGetDelete() {
        KvStateMachine sm = new KvStateMachine();
        assertFalse(sm.apply(new LogEntry(1, 1, Command.put("k", bytes("v1")))));
        assertTrue(sm.apply(new LogEntry(2, 1, Command.put("k", bytes("v2")))));
        assertArrayEquals(bytes("v2"), sm.get("k").orElseThrow());

        assertTrue(sm.apply(new LogEntry(3, 1, Command.delete("k"))));
        assertTrue(sm.get("k").isEmpty());
        assertFalse(sm.apply(new LogEntry(4, 1, Command.delete("k"))));
        assertEquals(4, sm.lastApplied());
    }

    @Test
    void noopChangesNoKeyButAdvancesLastApplied() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(new LogEntry(1, 1, Command.put("k", bytes("v"))));
        assertFalse(sm.apply(new LogEntry(2, 2, Command.noop())));
        assertArrayEquals(bytes("v"), sm.get("k").orElseThrow());
        assertEquals(1, sm.size());
        assertEquals(2, sm.lastApplied());
    }

    @Test
    void rejectsOutOfOrderOrDuplicateEntries() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(new LogEntry(1, 1, Command.put("a", bytes("1"))));
        assertThrows(IllegalStateException.class, () -> sm.apply(new LogEntry(1, 1, Command.put("a", bytes("1")))));
        assertThrows(IllegalStateException.class, () -> sm.apply(new LogEntry(3, 1, Command.put("a", bytes("1")))));
    }

    @Test
    void sameEntriesProduceSameStateOnEveryReplica() {
        List<LogEntry> log = List.of(
                new LogEntry(1, 1, Command.put("x", bytes("1"))),
                new LogEntry(2, 1, Command.put("y", bytes("2"))),
                new LogEntry(3, 1, Command.delete("x")),
                new LogEntry(4, 1, Command.put("z", bytes("3"))));
        KvStateMachine a = new KvStateMachine();
        KvStateMachine b = new KvStateMachine();
        log.forEach(a::apply);
        log.forEach(b::apply);

        for (String key : List.of("x", "y", "z")) {
            assertEquals(a.get(key).isPresent(), b.get(key).isPresent());
            a.get(key).ifPresent(v -> assertArrayEquals(v, b.get(key).orElseThrow()));
        }
        assertEquals(a.size(), b.size());
    }

    @Test
    void returnedValuesCannotMutateState() {
        KvStateMachine sm = new KvStateMachine();
        byte[] original = bytes("value");
        sm.apply(new LogEntry(1, 1, Command.put("k", original)));
        original[0] = 'X';
        sm.get("k").orElseThrow()[1] = 'Y';
        assertArrayEquals(bytes("value"), sm.get("k").orElseThrow());
    }

    @Test
    void restoredSnapshotHasTheSameStateAsApplyingTheEntries() {
        KvStateMachine source = new KvStateMachine();
        source.apply(new LogEntry(1, 1, Command.put("a", bytes("1"))));
        source.apply(new LogEntry(2, 1, Command.put("b", bytes("2"))));
        source.apply(new LogEntry(3, 2, Command.delete("a")));
        source.apply(new LogEntry(4, 2, Command.put("ключ", new byte[0])));
        byte[] snapshot = source.snapshot().encode();

        KvStateMachine target = new KvStateMachine();
        target.apply(new LogEntry(1, 1, Command.put("stale", bytes("x"))));
        target.restore(4, snapshot);

        assertEquals(4, target.lastApplied());
        assertEquals(2, target.size());
        assertTrue(target.get("a").isEmpty());
        assertTrue(target.get("stale").isEmpty());
        assertArrayEquals(bytes("2"), target.get("b").orElseThrow());
        assertArrayEquals(new byte[0], target.get("ключ").orElseThrow());
        assertArrayEquals(snapshot, target.snapshot().encode());
    }

    @Test
    void applyContinuesAfterTheSnapshotIndex() {
        KvStateMachine source = new KvStateMachine();
        source.apply(new LogEntry(1, 1, Command.put("k", bytes("v"))));
        KvStateMachine target = new KvStateMachine();
        target.restore(1, source.snapshot().encode());

        assertThrows(IllegalStateException.class, () -> target.apply(new LogEntry(1, 1, Command.put("k", bytes("v")))));
        assertTrue(target.apply(new LogEntry(2, 1, Command.put("k", bytes("w")))));
        assertArrayEquals(bytes("w"), target.get("k").orElseThrow());
    }

    @Test
    void theEncoderKeepsTheStateOfTheMomentItWasTaken() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(new LogEntry(1, 1, Command.put("k", bytes("before"))));
        StateMachine.SnapshotEncoder encoder = sm.snapshot();
        sm.apply(new LogEntry(2, 1, Command.put("k", bytes("after"))));
        sm.apply(new LogEntry(3, 1, Command.put("other", bytes("x"))));

        KvStateMachine restored = new KvStateMachine();
        restored.restore(1, encoder.encode());
        assertArrayEquals(bytes("before"), restored.get("k").orElseThrow());
        assertEquals(1, restored.size());
    }

    @Test
    void equalStatesEncodeToEqualBytesWhateverTheOrderOfWrites() {
        KvStateMachine a = new KvStateMachine();
        a.apply(new LogEntry(1, 1, Command.put("x", bytes("1"))));
        a.apply(new LogEntry(2, 1, Command.put("y", bytes("2"))));
        KvStateMachine b = new KvStateMachine();
        b.apply(new LogEntry(1, 1, Command.put("y", bytes("2"))));
        b.apply(new LogEntry(2, 1, Command.put("x", bytes("1"))));
        assertArrayEquals(a.snapshot().encode(), b.snapshot().encode());
    }

    @Test
    void emptyStateRoundTrips() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(new LogEntry(1, 1, Command.put("k", bytes("v"))));
        sm.restore(0, new KvStateMachine().snapshot().encode());
        assertEquals(0, sm.size());
        assertEquals(0, sm.lastApplied());
    }

    @Test
    void invalidSnapshotDataIsRefusedAndTheStateIsUnchanged() {
        KvStateMachine source = new KvStateMachine();
        source.apply(new LogEntry(1, 1, Command.put("k", bytes("v"))));
        byte[] good = source.snapshot().encode();

        KvStateMachine sm = new KvStateMachine();
        sm.apply(new LogEntry(1, 1, Command.put("mine", bytes("m"))));
        List<byte[]> bad = List.of(
                new byte[0],
                new byte[] {2, 0, 0, 0, 0}, // unknown version
                new byte[] {1, -1, -1, -1, -1}, // negative count
                Arrays.copyOf(good, good.length - 1), // cut short
                Arrays.copyOf(good, good.length + 1), // trailing byte
                new byte[] {1, 0, 0, 0, 1, 0, 0, 0, 1, (byte) 0xFF, 0, 0, 0, 0}, // key not UTF-8
                new byte[] {1, 0, 0, 0, 2, 0, 0, 0, 1, 'a', 0, 0, 0, 0, 0, 0, 0, 1, 'a', 0, 0, 0, 0}); // key twice
        for (byte[] data : bad) {
            assertThrows(IllegalArgumentException.class, () -> sm.restore(5, data), Arrays.toString(data));
        }
        assertThrows(IllegalArgumentException.class, () -> sm.restore(-1, good));
        assertEquals(1, sm.lastApplied());
        assertArrayEquals(bytes("m"), sm.get("mine").orElseThrow());
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
