package io.github.ncitakovic.raftkv.store;

import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.raft.StateMachine;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deterministic key-value state machine.
 *
 * <p>Given the same sequence of log entries, every replica ends up in the same state. That property
 * is what Raft relies on: consensus agrees on the order of commands, and each node applies them to
 * its own copy of this class.
 *
 * <p><b>Snapshot encoding</b> (big-endian), keys in sorted order so equal states encode to equal
 * bytes:
 *
 * <pre>
 * version (byte) | count (int) | count × [ keyLen (int) | key (UTF-8) | valueLen (int) | value ]
 * </pre>
 */
public final class KvStateMachine implements StateMachine {

    static final byte SNAPSHOT_VERSION = 1;

    // Replaced as a whole by restore(), so a reader sees the old map or the new one, never a mix.
    private volatile ConcurrentHashMap<String, byte[]> data = new ConcurrentHashMap<>();
    private volatile long lastApplied;

    /**
     * Applies {@code entry}. Entries must be applied in index order, exactly once.
     *
     * @return true if the entry changed an existing key (for DELETE: the key existed)
     */
    @Override
    public synchronized boolean apply(LogEntry entry) {
        if (entry.index() != lastApplied + 1) {
            throw new IllegalStateException(
                    "Out-of-order apply: last applied " + lastApplied + ", got " + entry.index());
        }
        Command c = entry.command();
        boolean existed = switch (c.type()) {
            case PUT -> data.put(c.key(), c.value()) != null;
            case DELETE -> data.remove(c.key()) != null;
            case NOOP -> false;
        };
        lastApplied = entry.index();
        return existed;
    }

    /**
     * Copies the map (the values are never changed in place, so they are shared); the encoder sorts
     * and serializes the copy.
     */
    @Override
    public synchronized SnapshotEncoder snapshot() {
        Map<String, byte[]> copy = Map.copyOf(data);
        return () -> encode(copy);
    }

    @Override
    public synchronized void restore(long lastIncludedIndex, byte[] snapshot) {
        if (lastIncludedIndex < 0) {
            throw new IllegalArgumentException("Negative snapshot index: " + lastIncludedIndex);
        }
        ConcurrentHashMap<String, byte[]> restored = decode(snapshot);
        data = restored;
        lastApplied = lastIncludedIndex;
    }

    public Optional<byte[]> get(String key) {
        byte[] value = data.get(key);
        return value == null ? Optional.empty() : Optional.of(value.clone());
    }

    public long lastApplied() {
        return lastApplied;
    }

    public int size() {
        return data.size();
    }

    // ---- snapshot encoding ----

    static byte[] encode(Map<String, byte[]> state) {
        TreeMap<String, byte[]> sorted = new TreeMap<>(state);
        List<byte[]> keys = new ArrayList<>(sorted.size());
        long size = 1 + Integer.BYTES;
        for (var e : sorted.entrySet()) {
            byte[] key = e.getKey().getBytes(StandardCharsets.UTF_8);
            keys.add(key);
            size += Integer.BYTES + key.length + Integer.BYTES + (long) e.getValue().length;
        }
        if (size > Integer.MAX_VALUE - 64) {
            throw new IllegalStateException("State too large for one snapshot: " + size + " bytes");
        }
        ByteBuffer buf = ByteBuffer.allocate((int) size).put(SNAPSHOT_VERSION).putInt(sorted.size());
        int i = 0;
        for (byte[] value : sorted.values()) {
            byte[] key = keys.get(i++);
            buf.putInt(key.length).put(key).putInt(value.length).put(value);
        }
        return buf.array();
    }

    static ConcurrentHashMap<String, byte[]> decode(byte[] snapshot) {
        ByteBuffer buf = ByteBuffer.wrap(snapshot);
        try {
            byte version = buf.get();
            if (version != SNAPSHOT_VERSION) {
                throw new IllegalArgumentException("Unsupported snapshot encoding version " + version);
            }
            int count = buf.getInt();
            if (count < 0) {
                throw new IllegalArgumentException("Negative key count " + count);
            }
            ConcurrentHashMap<String, byte[]> out = new ConcurrentHashMap<>();
            for (int i = 0; i < count; i++) {
                String key = utf8(bytes(buf));
                if (out.put(key, bytes(buf)) != null) {
                    throw new IllegalArgumentException("Key appears twice in the snapshot: " + key);
                }
            }
            if (buf.hasRemaining()) {
                throw new IllegalArgumentException(buf.remaining() + " unexpected bytes after the last key");
            }
            return out;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("Snapshot data ends too early", e);
        }
    }

    private static byte[] bytes(ByteBuffer buf) {
        int length = buf.getInt();
        if (length < 0 || length > buf.remaining()) {
            throw new IllegalArgumentException("Bad length " + length + " with " + buf.remaining() + " bytes left");
        }
        byte[] out = new byte[length];
        buf.get(out);
        return out;
    }

    private static String utf8(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("A key is not valid UTF-8", e);
        }
    }
}
