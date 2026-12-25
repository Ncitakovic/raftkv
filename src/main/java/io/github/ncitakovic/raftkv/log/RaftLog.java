package io.github.ncitakovic.raftkv.log;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Raft log on local disk: entries with a term, checksummed and fsync'd, plus deletion of a
 * suffix, which a follower needs when its log conflicts with the leader's, and of a prefix, once a
 * snapshot covers it.
 *
 * <p>File layout (big-endian):
 *
 * <pre>
 * file header: magic "RLOG" (int) | version 2 (byte) | baseIndex (long) | baseTerm (long)
 * record:      length (int) | crc32 of payload (int) | payload
 * payload:     index (long) | term (long) | type (byte) | keyLen (int) | key | valueLen (int) | value
 * </pre>
 *
 * <p><b>Base.</b> Entries up to {@code baseIndex} are deleted because a snapshot covers them
 * ({@link #compactUpTo}); the first record has index {@code baseIndex + 1}. {@code baseTerm} is the
 * term of the entry at {@code baseIndex}, still needed for the consistency check of the next entry.
 * A version-1 file (milestones 3–5) has only magic and version in its header and base 0; it is read
 * as it is and rewritten as version 2 at its first compaction.
 *
 * <p><b>Recovery:</b> records are replayed until the first one that
 * is incomplete or fails its checksum, and the file is cut there. That is the torn tail of a crash
 * during an append, which was never fsync'd and so never acknowledged. Records that pass their
 * checksum but break the log's shape (an index gap, a term going backwards), a wrong magic number or
 * an unknown version are not crash damage: opening fails, and the file is left as it is. The same
 * goes for a damaged record with an intact one after it, because the entries from there on may have
 * been acknowledged. The one exception is a batch (one fsync for several records) that lost a disk
 * sector in a power failure while later ones were written: a lost sector past the old end of the
 * file reads as zeros, and then the batch is cut like any torn tail.
 * What is left after recovery is forced to disk, since a process killed between write and fsync
 * leaves records that are intact but only in the OS cache.
 *
 * <p><b>Durability.</b> {@link #append} and {@link #truncateFrom} return only after the change is
 * forced to disk. A crash between a truncate and the following append leaves a shorter log, which
 * is safe: the leader sends the missing entries again.
 *
 * <p>All entries after the base are also kept in memory. Not thread-safe: only the Raft thread
 * uses it.
 */
public final class RaftLog implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(RaftLog.class);

    /** "RLOG" in ASCII. */
    static final int MAGIC = 0x524C4F47;
    static final byte VERSION = 2;
    static final byte VERSION_1 = 1;
    static final int V1_HEADER_BYTES = Integer.BYTES + 1;
    static final int FILE_HEADER_BYTES = V1_HEADER_BYTES + Long.BYTES * 2;
    static final String TMP_SUFFIX = ".tmp";
    private static final int RECORD_HEADER_BYTES = Integer.BYTES * 2;
    /** Upper bound on one record, to reject garbage lengths from a damaged file. */
    static final int MAX_RECORD_BYTES = 16 * 1024 * 1024;
    /** Payload of an entry with an empty key and value. */
    private static final int MIN_PAYLOAD_BYTES = Long.BYTES * 2 + 1 + Integer.BYTES * 2;
    /** The smallest unit a disk writes all or nothing. */
    private static final int SECTOR_BYTES = 512;
    private static final int SCAN_WINDOW_BYTES = 64 * 1024;

    private final Path file;
    private FileChannel channel;
    private long baseIndex;
    private long baseTerm;
    /** {@code entries.get(i)} has index {@code baseIndex + i + 1}. */
    private final List<LogEntry> entries;
    /** File offset at which the record of {@code entries.get(i)} starts. */
    private final List<Long> offsets;
    private long endOffset;
    private long appendSyncs;

    private RaftLog(Path file, FileChannel channel, long baseIndex, long baseTerm, List<LogEntry> entries,
            List<Long> offsets, long endOffset) {
        this.file = file;
        this.channel = channel;
        this.baseIndex = baseIndex;
        this.baseTerm = baseTerm;
        this.entries = entries;
        this.offsets = offsets;
        this.endOffset = endOffset;
    }

    /**
     * Opens the log at {@code file}, creating an empty one if there is none. A leftover
     * {@code <file>.tmp} is from a compaction that never finished and is deleted.
     */
    public static RaftLog open(Path file) throws IOException {
        Path parent = file.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = tmpFile(file);
        if (Files.deleteIfExists(tmp)) {
            log.warn("Discarded unfinished log compaction {}", tmp);
        }
        FileChannel channel = FileChannel.open(file,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            return open(file, channel);
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    /** Package-private for tests, which pass a channel that records fsyncs. */
    static RaftLog open(Path file, FileChannel channel) throws IOException {
        long size = channel.size();
        if (size < V1_HEADER_BYTES) {
            return startEmpty(file, channel, size);
        }
        ByteBuffer start = ByteBuffer.allocate(V1_HEADER_BYTES);
        readFully(channel, start, 0);
        start.flip();
        if (start.getInt() != MAGIC) {
            throw new IOException(file + " is not a RaftKV Raft log");
        }
        byte version = start.get();
        long base = 0;
        long term = 0;
        long headerBytes;
        if (version == VERSION_1) {
            headerBytes = V1_HEADER_BYTES;
        } else if (version == VERSION) {
            if (size < FILE_HEADER_BYTES) {
                // Only a new file is written in place, so this is a crash while creating it.
                return startEmpty(file, channel, size);
            }
            ByteBuffer rest = ByteBuffer.allocate(Long.BYTES * 2);
            readFully(channel, rest, V1_HEADER_BYTES);
            rest.flip();
            base = rest.getLong();
            term = rest.getLong();
            if (base < 0 || term < 0 || (base == 0) != (term == 0)) {
                throw new IOException("Invalid base " + base + " / term " + term + " in " + file);
            }
            headerBytes = FILE_HEADER_BYTES;
        } else {
            throw new IOException("Unsupported Raft log version " + version + " in " + file);
        }

        List<LogEntry> entries = new ArrayList<>();
        List<Long> offsets = new ArrayList<>();
        long validEnd = replay(file, channel, headerBytes, base, term, entries, offsets);
        if (validEnd < size) {
            long damagedIndex = base + entries.size() + 1;
            long intact = findIntactRecord(channel, validEnd + 1, size, damagedIndex);
            if (intact >= 0 && !lostASector(channel, validEnd, intact)) {
                throw new IOException("Raft log " + file + " is damaged at offset " + validEnd + " (entry " + damagedIndex
                        + "), before an intact record at offset " + intact + ". Refusing to start: cutting the log"
                        + " there could lose acknowledged writes.");
            }
            log.warn("Truncating {} bytes of torn or corrupt data at the end of {}", size - validEnd, file);
            channel.truncate(validEnd);
        }
        channel.force(true); // intact records may be only in the OS cache; from here on they count as stored
        log.info("Opened Raft log {} with {} entries after base {}", file, entries.size(), base);
        return new RaftLog(file, channel, base, term, entries, offsets, validEnd);
    }

    /** A new file, or a crash while its header was being written: no record can exist yet. */
    private static RaftLog startEmpty(Path file, FileChannel channel, long size) throws IOException {
        if (size > 0) {
            log.warn("Raft log {} has an incomplete header ({} bytes); starting it empty", file, size);
        }
        channel.truncate(0);
        writeFully(channel, header(0, 0), 0);
        channel.force(true);
        return new RaftLog(file, channel, 0, 0, new ArrayList<>(), new ArrayList<>(), FILE_HEADER_BYTES);
    }

    private static ByteBuffer header(long baseIndex, long baseTerm) {
        return ByteBuffer.allocate(FILE_HEADER_BYTES).putInt(MAGIC).put(VERSION).putLong(baseIndex).putLong(baseTerm)
                .flip();
    }

    private static Path tmpFile(Path file) {
        return file.resolveSibling(file.getFileName() + TMP_SUFFIX);
    }

    /** Index of the last entry deleted by compaction (covered by a snapshot), or 0. */
    public long baseIndex() {
        return baseIndex;
    }

    /** Term of the entry at {@link #baseIndex()}, or 0. */
    public long baseTerm() {
        return baseTerm;
    }

    /** Index of the last entry (the base if no entry follows it), or 0 if the log is empty. */
    public long lastIndex() {
        return baseIndex + entries.size();
    }

    /** Term of the last entry (the base's if no entry follows it), or 0 if the log is empty. */
    public long lastTerm() {
        return entries.isEmpty() ? baseTerm : entries.get(entries.size() - 1).term();
    }

    /**
     * Term of the entry at {@code index}: the base term at {@link #baseIndex()} (0 for index 0, the
     * empty prefix every log shares).
     *
     * @throws IndexOutOfBoundsException if {@code index} is below the base or past the end
     */
    public long termAt(long index) {
        return index == baseIndex ? baseTerm : entry(index).term();
    }

    /** @throws IndexOutOfBoundsException if there is no entry at {@code index}, or it was compacted */
    public LogEntry entry(long index) {
        if (index <= baseIndex || index > lastIndex()) {
            throw new IndexOutOfBoundsException("No entry at index " + index + "; entries are "
                    + (baseIndex + 1) + ".." + lastIndex());
        }
        return entries.get((int) (index - baseIndex - 1));
    }

    /**
     * Up to {@code maxEntries} entries starting at {@code fromIndex}, in order. Empty if
     * {@code fromIndex} is just past the end.
     */
    public List<LogEntry> entriesFrom(long fromIndex, int maxEntries) {
        if (fromIndex <= baseIndex || fromIndex > lastIndex() + 1) {
            throw new IndexOutOfBoundsException(
                    "fromIndex " + fromIndex + " outside " + (baseIndex + 1) + ".." + (lastIndex() + 1));
        }
        if (maxEntries < 0) {
            throw new IllegalArgumentException("maxEntries must not be negative: " + maxEntries);
        }
        int from = (int) (fromIndex - baseIndex - 1);
        int to = (int) Math.min(entries.size(), (long) from + maxEntries);
        return List.copyOf(entries.subList(from, to));
    }

    /**
     * Appends {@code command} as a new entry of {@code term}: what a leader does. Returns after the
     * entry is on disk.
     *
     * @return the new entry's index
     */
    public long append(long term, Command command) throws IOException {
        long index = lastIndex() + 1;
        append(List.of(new LogEntry(index, term, command)));
        return index;
    }

    /**
     * Appends entries received from a leader, with one fsync for all of them. They must continue the
     * log: the first has index {@code lastIndex() + 1}, indexes are consecutive, and terms never go
     * down. If writing fails, the log must not be used again (the node stops).
     */
    public void append(List<LogEntry> newEntries) throws IOException {
        if (newEntries.isEmpty()) {
            return;
        }
        long expectedIndex = lastIndex() + 1;
        long previousTerm = lastTerm();
        List<byte[]> records = new ArrayList<>(newEntries.size());
        int totalBytes = 0;
        for (LogEntry entry : newEntries) {
            Objects.requireNonNull(entry, "entry");
            if (entry.index() != expectedIndex) {
                throw new IllegalArgumentException(
                        "Expected an entry at index " + expectedIndex + " but got " + entry.index());
            }
            if (entry.term() < previousTerm) {
                throw new IllegalArgumentException("Term goes backwards at index " + entry.index()
                        + ": " + entry.term() + " after " + previousTerm);
            }
            byte[] record = record(entry);
            records.add(record);
            totalBytes = Math.addExact(totalBytes, record.length);
            expectedIndex++;
            previousTerm = entry.term();
        }

        ByteBuffer buffer = ByteBuffer.allocate(totalBytes);
        records.forEach(buffer::put);
        buffer.flip();
        writeFully(channel, buffer, endOffset);
        channel.force(false);
        appendSyncs++;

        long offset = endOffset;
        for (int i = 0; i < newEntries.size(); i++) {
            entries.add(newEntries.get(i));
            offsets.add(offset);
            offset += records.get(i).length;
        }
        endOffset = offset;
    }

    /**
     * Deletes the entry at {@code index} and every entry after it, on disk and in memory, and
     * returns after the change is on disk. A follower does this when its entry at {@code index}
     * conflicts with the leader's. Deleting from {@code lastIndex() + 1} changes nothing.
     */
    public void truncateFrom(long index) throws IOException {
        if (index <= baseIndex || index > lastIndex() + 1) {
            throw new IndexOutOfBoundsException("Cannot truncate from " + index + "; valid range is "
                    + (baseIndex + 1) + ".." + (lastIndex() + 1));
        }
        if (index == lastIndex() + 1) {
            return;
        }
        int from = (int) (index - baseIndex - 1);
        long newEnd = offsets.get(from);
        channel.truncate(newEnd);
        channel.force(true);
        entries.subList(from, entries.size()).clear();
        offsets.subList(from, offsets.size()).clear();
        endOffset = newEnd;
        log.info("Deleted Raft log entries from index {} on", index);
    }

    /**
     * Deletes every entry up to and including {@code index}, which a snapshot now covers; the entry
     * at {@code index} must have term {@code term}. The entries after it are written to
     * {@code <file>.tmp} with the new base, fsync'd, and renamed over the log, so a crash leaves the
     * old log or the new one. Compacting up to the base or below changes nothing.
     *
     * @throws IllegalArgumentException if {@code index} is past the end or its term is not {@code term}
     * @throws IOException if writing fails; the log must not be used again (the node stops)
     */
    public void compactUpTo(long index, long term) throws IOException {
        if (index <= baseIndex) {
            return;
        }
        if (index > lastIndex()) {
            throw new IllegalArgumentException("Cannot compact up to " + index + "; last index is " + lastIndex());
        }
        if (termAt(index) != term) {
            throw new IllegalArgumentException("Entry " + index + " has term " + termAt(index) + ", not " + term);
        }
        List<LogEntry> kept = List.copyOf(entries.subList((int) (index - baseIndex), entries.size()));
        rewrite(index, term, kept);
        log.info("Compacted Raft log up to index {} (term {}); {} entries left", index, term, kept.size());
    }

    /**
     * Deletes the whole log and starts it again after {@code index}, of {@code term}: what a follower
     * does when it installs a snapshot its log does not match. Written like {@link #compactUpTo}.
     */
    public void resetTo(long index, long term) throws IOException {
        if (index < 0 || term < 0 || (index == 0) != (term == 0)) {
            throw new IllegalArgumentException("Invalid base " + index + " / term " + term);
        }
        rewrite(index, term, List.of());
        log.info("Reset Raft log to start after index {} (term {})", index, term);
    }

    /** Replaces the file with one holding {@code kept} after the given base; then memory. */
    private void rewrite(long newBaseIndex, long newBaseTerm, List<LogEntry> kept) throws IOException {
        Path tmp = tmpFile(file);
        List<Long> newOffsets = new ArrayList<>(kept.size());
        long offset = FILE_HEADER_BYTES;
        try (FileChannel out = FileChannel.open(tmp,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeFully(out, header(newBaseIndex, newBaseTerm), 0);
            for (LogEntry entry : kept) {
                byte[] record = record(entry);
                writeFully(out, ByteBuffer.wrap(record), offset);
                newOffsets.add(offset);
                offset += record.length;
            }
            out.force(true);
        }
        // An open file cannot be renamed over on Windows, so close it first. If the rename fails, the
        // old file is untouched; the caller stops the node either way.
        channel.close();
        AtomicFiles.moveIntoPlace(tmp, file);
        channel = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
        baseIndex = newBaseIndex;
        baseTerm = newBaseTerm;
        entries.clear();
        entries.addAll(kept);
        offsets.clear();
        offsets.addAll(newOffsets);
        endOffset = offset;
    }

    /** How many fsyncs {@link #append} has done since the log was opened: one per call that wrote something. */
    public long appendSyncs() {
        return appendSyncs;
    }

    public Path file() {
        return file;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    // ---- encoding ----

    /** The full on-disk record (header and payload) of {@code entry}. */
    static byte[] record(LogEntry entry) {
        byte[] payload = encode(entry);
        CRC32 crc = new CRC32();
        crc.update(payload);
        return ByteBuffer.allocate(RECORD_HEADER_BYTES + payload.length)
                .putInt(payload.length)
                .putInt((int) crc.getValue())
                .put(payload)
                .array();
    }

    private static byte[] encode(LogEntry entry) {
        Command c = entry.command();
        byte[] key = c.key().getBytes(StandardCharsets.UTF_8);
        byte[] value = c.value();
        long size = Long.BYTES * 2L + 1 + Integer.BYTES + key.length + Integer.BYTES + (long) value.length;
        if (size > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("Record too large: " + size + " bytes");
        }
        return ByteBuffer.allocate((int) size)
                .putLong(entry.index())
                .putLong(entry.term())
                .put(c.type().code())
                .putInt(key.length).put(key)
                .putInt(value.length).put(value)
                .array();
    }

    private static LogEntry decode(byte[] payload) {
        ByteBuffer buf = ByteBuffer.wrap(payload);
        long index = buf.getLong();
        long term = buf.getLong();
        Command.Type type = Command.Type.fromCode(buf.get());
        byte[] key = new byte[buf.getInt()];
        buf.get(key);
        byte[] value = new byte[buf.getInt()];
        buf.get(value);
        return new LogEntry(index, term, new Command(type, new String(key, StandardCharsets.UTF_8), value));
    }

    // ---- recovery ----

    /** Reads records into the lists; returns the offset just past the last intact record. */
    private static long replay(Path file, FileChannel channel, long headerBytes, long baseIndex, long baseTerm,
            List<LogEntry> out, List<Long> offsets) throws IOException {
        long position = headerBytes;
        long size = channel.size();
        ByteBuffer header = ByteBuffer.allocate(RECORD_HEADER_BYTES);
        while (position + RECORD_HEADER_BYTES <= size) {
            header.clear();
            readFully(channel, header, position);
            header.flip();
            int length = header.getInt();
            int expectedCrc = header.getInt();
            if (length <= 0 || length > MAX_RECORD_BYTES || position + RECORD_HEADER_BYTES + length > size) {
                break;
            }
            ByteBuffer payload = ByteBuffer.allocate(length);
            readFully(channel, payload, position + RECORD_HEADER_BYTES);
            CRC32 crc = new CRC32();
            crc.update(payload.array());
            if ((int) crc.getValue() != expectedCrc) {
                break;
            }
            LogEntry entry;
            try {
                entry = decode(payload.array());
            } catch (RuntimeException e) {
                throw new IOException("Unreadable record at offset " + position + " in " + file, e);
            }
            long expectedIndex = baseIndex + out.size() + 1L;
            if (entry.index() != expectedIndex) {
                throw new IOException("Raft log index gap in " + file + ": expected " + expectedIndex
                        + " but found " + entry.index());
            }
            long previousTerm = out.isEmpty() ? baseTerm : out.get(out.size() - 1).term();
            if (entry.term() < previousTerm) {
                throw new IOException("Raft log term goes backwards in " + file + " at index " + entry.index()
                        + ": " + entry.term() + " after " + previousTerm);
            }
            out.add(entry);
            offsets.add(position);
            position += RECORD_HEADER_BYTES + length;
        }
        return position;
    }

    /**
     * Offset of the first intact record at {@code from} or later that holds an entry after
     * {@code damagedIndex}, or -1. Looks at every offset, because the damaged length cannot be trusted.
     */
    private static long findIntactRecord(FileChannel channel, long from, long size, long damagedIndex)
            throws IOException {
        int needed = RECORD_HEADER_BYTES + Long.BYTES; // length, checksum, index
        long maxIndex = damagedIndex + size / MIN_PAYLOAD_BYTES;
        ByteBuffer window = ByteBuffer.allocate(SCAN_WINDOW_BYTES);
        long position = from;
        while (position + needed <= size) {
            window.clear().limit((int) Math.min(window.capacity(), size - position));
            readFully(channel, window, position);
            int candidates = window.limit() - needed + 1;
            for (int i = 0; i < candidates; i++) {
                int length = window.getInt(i);
                long index = window.getLong(i + RECORD_HEADER_BYTES);
                long payloadAt = position + i + RECORD_HEADER_BYTES;
                if (length < MIN_PAYLOAD_BYTES || length > MAX_RECORD_BYTES || payloadAt + length > size
                        || index <= damagedIndex || index > maxIndex) {
                    continue;
                }
                ByteBuffer payload = ByteBuffer.allocate(length);
                readFully(channel, payload, payloadAt);
                CRC32 crc = new CRC32();
                crc.update(payload.array());
                if ((int) crc.getValue() == window.getInt(i + Integer.BYTES)) {
                    return position + i;
                }
            }
            position += candidates;
        }
        return -1;
    }

    /**
     * Whether a disk sector in {@code from..to} is all zeros (of the first one, the part after
     * {@code from}): the trace of a sector that was never written. Fewer bytes of that first sector
     * than a record's length field prove nothing, because the high bytes of any length are zeros.
     */
    private static boolean lostASector(FileChannel channel, long from, long to) throws IOException {
        long start = from;
        while (true) {
            long end = (start / SECTOR_BYTES + 1) * SECTOR_BYTES;
            if (end > to) {
                return false; // shares its sector with the intact record, so it was written
            }
            ByteBuffer sector = ByteBuffer.allocate((int) (end - start));
            readFully(channel, sector, start);
            boolean zeros = sector.capacity() >= Integer.BYTES;
            for (byte b : sector.array()) {
                zeros &= b == 0;
            }
            if (zeros) {
                return true;
            }
            start = end;
        }
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long p = position;
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer, p);
            if (n < 0) {
                throw new IOException("Unexpected end of log file");
            }
            p += n;
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long p = position;
        while (buffer.hasRemaining()) {
            p += channel.write(buffer, p);
        }
    }
}
