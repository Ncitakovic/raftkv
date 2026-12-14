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
 * suffix, which a follower needs when its log conflicts with the leader's.
 *
 * <p>File layout (big-endian):
 *
 * <pre>
 * file header: magic "RLOG" (int) | version (byte)
 * record:      length (int) | crc32 of payload (int) | payload
 * payload:     index (long) | term (long) | type (byte) | keyLen (int) | key | valueLen (int) | value
 * </pre>
 *
 * <p><b>Recovery</b> works as in {@link WriteAheadLog}: records are replayed until the first one that
 * is incomplete or fails its checksum, and the file is cut there. That is the torn tail of a crash
 * during an append, which was never fsync'd and so never acknowledged. Records that pass their
 * checksum but break the log's shape (an index gap, a term going backwards), a wrong magic number or
 * an unknown version are not crash damage: opening fails, and the file is left as it is.
 *
 * <p><b>Durability.</b> {@link #append} and {@link #truncateFrom} return only after the change is
 * forced to disk. A crash between a truncate and the following append leaves a shorter log, which
 * is safe: the leader sends the missing entries again.
 *
 * <p>All entries are also kept in memory (until snapshots, milestone 6). Not thread-safe: only the
 * Raft thread uses it.
 */
public final class RaftLog implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(RaftLog.class);

    /** "RLOG" in ASCII. */
    static final int MAGIC = 0x524C4F47;
    static final byte VERSION = 1;
    static final int FILE_HEADER_BYTES = Integer.BYTES + 1;
    private static final int RECORD_HEADER_BYTES = Integer.BYTES * 2;
    /** Upper bound on one record, to reject garbage lengths from a damaged file. */
    static final int MAX_RECORD_BYTES = 16 * 1024 * 1024;

    private final Path file;
    private final FileChannel channel;
    /** {@code entries.get(i)} has index {@code i + 1}. */
    private final List<LogEntry> entries;
    /** File offset at which the record of {@code entries.get(i)} starts. */
    private final List<Long> offsets;
    private long endOffset;

    private RaftLog(Path file, FileChannel channel, List<LogEntry> entries, List<Long> offsets, long endOffset) {
        this.file = file;
        this.channel = channel;
        this.entries = entries;
        this.offsets = offsets;
        this.endOffset = endOffset;
    }

    /** Opens the log at {@code file}, creating an empty one if there is none. */
    public static RaftLog open(Path file) throws IOException {
        Path parent = file.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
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

    private static RaftLog open(Path file, FileChannel channel) throws IOException {
        long size = channel.size();
        if (size < FILE_HEADER_BYTES) {
            // A new file, or a crash while its header was being written: no record can exist yet.
            if (size > 0) {
                log.warn("Raft log {} has an incomplete header ({} bytes); starting it empty", file, size);
            }
            ByteBuffer header = ByteBuffer.allocate(FILE_HEADER_BYTES).putInt(MAGIC).put(VERSION).flip();
            channel.truncate(0);
            writeFully(channel, header, 0);
            channel.force(true);
            return new RaftLog(file, channel, new ArrayList<>(), new ArrayList<>(), FILE_HEADER_BYTES);
        }

        ByteBuffer header = ByteBuffer.allocate(FILE_HEADER_BYTES);
        readFully(channel, header, 0);
        header.flip();
        if (header.getInt() != MAGIC) {
            throw new IOException(file + " is not a RaftKV Raft log");
        }
        byte version = header.get();
        if (version != VERSION) {
            throw new IOException("Unsupported Raft log version " + version + " in " + file);
        }

        List<LogEntry> entries = new ArrayList<>();
        List<Long> offsets = new ArrayList<>();
        long validEnd = replay(file, channel, entries, offsets);
        if (validEnd < size) {
            log.warn("Truncating {} bytes of torn or corrupt data at the end of {}", size - validEnd, file);
            channel.truncate(validEnd);
            channel.force(true);
        }
        log.info("Opened Raft log {} with {} entries", file, entries.size());
        return new RaftLog(file, channel, entries, offsets, validEnd);
    }

    /** Index of the last entry, or 0 if the log is empty. */
    public long lastIndex() {
        return entries.size();
    }

    /** Term of the last entry, or 0 if the log is empty. */
    public long lastTerm() {
        return entries.isEmpty() ? 0 : entries.get(entries.size() - 1).term();
    }

    /**
     * Term of the entry at {@code index}; 0 for index 0 (the empty prefix every log shares).
     *
     * @throws IndexOutOfBoundsException if there is no entry at {@code index}
     */
    public long termAt(long index) {
        return index == 0 ? 0 : entry(index).term();
    }

    /** @throws IndexOutOfBoundsException if there is no entry at {@code index} */
    public LogEntry entry(long index) {
        if (index < 1 || index > lastIndex()) {
            throw new IndexOutOfBoundsException("No entry at index " + index + "; last index is " + lastIndex());
        }
        return entries.get((int) (index - 1));
    }

    /**
     * Up to {@code maxEntries} entries starting at {@code fromIndex}, in order. Empty if
     * {@code fromIndex} is just past the end.
     */
    public List<LogEntry> entriesFrom(long fromIndex, int maxEntries) {
        if (fromIndex < 1 || fromIndex > lastIndex() + 1) {
            throw new IndexOutOfBoundsException("fromIndex " + fromIndex + " outside 1.." + (lastIndex() + 1));
        }
        if (maxEntries < 0) {
            throw new IllegalArgumentException("maxEntries must not be negative: " + maxEntries);
        }
        int from = (int) (fromIndex - 1);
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
        if (index < 1 || index > lastIndex() + 1) {
            throw new IndexOutOfBoundsException("Cannot truncate from " + index + "; valid range is 1.." + (lastIndex() + 1));
        }
        if (index == lastIndex() + 1) {
            return;
        }
        int from = (int) (index - 1);
        long newEnd = offsets.get(from);
        channel.truncate(newEnd);
        channel.force(true);
        entries.subList(from, entries.size()).clear();
        offsets.subList(from, offsets.size()).clear();
        endOffset = newEnd;
        log.info("Deleted Raft log entries from index {} on", index);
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
    private static long replay(Path file, FileChannel channel, List<LogEntry> out, List<Long> offsets)
            throws IOException {
        long position = FILE_HEADER_BYTES;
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
            long expectedIndex = out.size() + 1L;
            if (entry.index() != expectedIndex) {
                throw new IOException("Raft log index gap in " + file + ": expected " + expectedIndex
                        + " but found " + entry.index());
            }
            long previousTerm = out.isEmpty() ? 0 : out.get(out.size() - 1).term();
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
