package io.github.ncitakovic.raftkv.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Optional;
import java.util.zip.CRC32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The latest snapshot of a node, in the file {@code snapshot} of its data directory.
 *
 * <p>File layout (big-endian):
 *
 * <pre>
 * magic "RSNP" (int) | version (byte) | lastIncludedIndex (long) | lastIncludedTerm (long)
 * | dataLength (int) | data | crc32 of every byte before it (int)
 * </pre>
 *
 * <p><b>Writing.</b> The snapshot is written to {@code snapshot.tmp} and fsync'd, then renamed over
 * {@code snapshot} ({@link AtomicFiles#moveIntoPlace}). A crash leaves the old snapshot or the new
 * one, never part of one; a leftover {@code snapshot.tmp} is from a write that never finished and
 * is deleted on {@link #load}.
 *
 * <p><b>A damaged snapshot stops the node.</b> Since the rename is atomic, a bad checksum, magic
 * number, version or length is not crash damage. The log entries the snapshot covers may already be
 * deleted, so starting without it would lose committed writes: {@link #load} throws instead.
 */
public final class SnapshotFile {

    private static final Logger log = LoggerFactory.getLogger(SnapshotFile.class);

    public static final String FILE_NAME = "snapshot";
    public static final String TMP_FILE_NAME = "snapshot.tmp";
    /** "RSNP" in ASCII. */
    static final int MAGIC = 0x52534E50;
    static final byte VERSION = 1;
    static final int HEADER_BYTES = Integer.BYTES + 1 + Long.BYTES * 2 + Integer.BYTES;

    private SnapshotFile() {}

    /**
     * Writes {@code snapshot} as the snapshot in {@code dir}, replacing any older one. Returns after
     * it is on disk.
     */
    public static void write(Path dir, Snapshot snapshot) throws IOException {
        Files.createDirectories(dir);
        Path tmp = dir.resolve(TMP_FILE_NAME);
        byte[] data = snapshot.data();
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES)
                .putInt(MAGIC)
                .put(VERSION)
                .putLong(snapshot.lastIncludedIndex())
                .putLong(snapshot.lastIncludedTerm())
                .putInt(data.length)
                .flip();
        CRC32 crc = new CRC32();
        crc.update(header.array());
        crc.update(data);
        ByteBuffer trailer = ByteBuffer.allocate(Integer.BYTES).putInt((int) crc.getValue()).flip();
        try (FileChannel ch = FileChannel.open(tmp,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeFully(ch, header);
            writeFully(ch, ByteBuffer.wrap(data));
            writeFully(ch, trailer);
            ch.force(true);
        }
        AtomicFiles.moveIntoPlace(tmp, dir.resolve(FILE_NAME));
        log.info("Wrote {}", snapshot);
    }

    /**
     * The snapshot in {@code dir}, or empty if this node has none yet.
     *
     * @throws IOException if the snapshot file exists but is damaged or of an unknown version
     */
    public static Optional<Snapshot> load(Path dir) throws IOException {
        Path tmp = dir.resolve(TMP_FILE_NAME);
        if (Files.deleteIfExists(tmp)) {
            log.warn("Discarded unfinished snapshot write {}", tmp);
        }
        Path file = dir.resolve(FILE_NAME);
        if (!Files.exists(file)) {
            return Optional.empty();
        }
        Snapshot snapshot = decode(file, Files.readAllBytes(file));
        log.info("Loaded {}", snapshot);
        return Optional.of(snapshot);
    }

    static Snapshot decode(Path file, byte[] bytes) throws IOException {
        if (bytes.length < HEADER_BYTES + Integer.BYTES) {
            throw damaged(file, "file is too short (" + bytes.length + " bytes)");
        }
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, bytes.length - Integer.BYTES);
        int storedCrc = ByteBuffer.wrap(bytes, bytes.length - Integer.BYTES, Integer.BYTES).getInt();
        if ((int) crc.getValue() != storedCrc) {
            throw damaged(file, "checksum mismatch");
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        if (buf.getInt() != MAGIC) {
            throw damaged(file, "not a RaftKV snapshot");
        }
        byte version = buf.get();
        if (version != VERSION) {
            throw damaged(file, "unsupported version " + version);
        }
        long index = buf.getLong();
        long term = buf.getLong();
        int length = buf.getInt();
        if (length < 0 || length != bytes.length - HEADER_BYTES - Integer.BYTES) {
            throw damaged(file, "data length " + length + " does not match the file size");
        }
        byte[] data = new byte[length];
        buf.get(data);
        try {
            return new Snapshot(index, term, data);
        } catch (IllegalArgumentException e) {
            throw damaged(file, e.getMessage());
        }
    }

    private static IOException damaged(Path file, String reason) {
        return new IOException("Snapshot " + file + " is damaged (" + reason + "). Refusing to start: the log "
                + "entries it covers may be deleted, so starting without it could lose committed writes.");
    }

    private static void writeFully(FileChannel ch, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            ch.write(buf);
        }
    }
}
