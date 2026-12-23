package io.github.ncitakovic.raftkv.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Optional;
import java.util.zip.CRC32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotFileTest {

    @TempDir
    Path dir;

    @Test
    void noSnapshotYet() throws IOException {
        assertEquals(Optional.empty(), SnapshotFile.load(dir));
    }

    @Test
    void roundTrip() throws IOException {
        Snapshot snapshot = new Snapshot(1234, 7, bytes("state"));
        SnapshotFile.write(dir, snapshot);

        assertEquals(Optional.of(snapshot), SnapshotFile.load(dir));
        assertFalse(Files.exists(dir.resolve(SnapshotFile.TMP_FILE_NAME)));
    }

    @Test
    void emptyDataRoundTrips() throws IOException {
        Snapshot snapshot = new Snapshot(0, 0, new byte[0]);
        SnapshotFile.write(dir, snapshot);
        assertEquals(Optional.of(snapshot), SnapshotFile.load(dir));
    }

    @Test
    void aNewerSnapshotReplacesTheOlder() throws IOException {
        SnapshotFile.write(dir, new Snapshot(10, 1, bytes("old")));
        Snapshot newer = new Snapshot(20, 2, bytes("new, and longer"));
        SnapshotFile.write(dir, newer);
        assertEquals(Optional.of(newer), SnapshotFile.load(dir));
    }

    @Test
    void writingCreatesTheDirectory() throws IOException {
        Path nested = dir.resolve("a").resolve("b");
        SnapshotFile.write(nested, new Snapshot(1, 1, bytes("x")));
        assertTrue(SnapshotFile.load(nested).isPresent());
    }

    /** A crash after writing the temp file but before the rename: the old snapshot is still the truth. */
    @Test
    void unfinishedWriteIsDiscardedAndTheOldSnapshotWins() throws IOException {
        Snapshot old = new Snapshot(10, 1, bytes("old"));
        SnapshotFile.write(dir, old);
        Files.write(dir.resolve(SnapshotFile.TMP_FILE_NAME), bytes("half of a newer snapshot"));

        assertEquals(Optional.of(old), SnapshotFile.load(dir));
        assertFalse(Files.exists(dir.resolve(SnapshotFile.TMP_FILE_NAME)));
    }

    @Test
    void aStrayTempFileWithoutASnapshotMeansNoSnapshot() throws IOException {
        Files.write(dir.resolve(SnapshotFile.TMP_FILE_NAME), bytes("garbage"));
        assertEquals(Optional.empty(), SnapshotFile.load(dir));
        assertFalse(Files.exists(dir.resolve(SnapshotFile.TMP_FILE_NAME)));
    }

    @Test
    void aFlippedByteStopsTheNode() throws IOException {
        SnapshotFile.write(dir, new Snapshot(10, 1, bytes("state")));
        Path file = dir.resolve(SnapshotFile.FILE_NAME);
        byte[] content = Files.readAllBytes(file);
        content[SnapshotFile.HEADER_BYTES + 1] ^= 0x01; // inside the data
        Files.write(file, content);

        IOException e = assertThrows(IOException.class, () -> SnapshotFile.load(dir));
        assertTrue(e.getMessage().contains("checksum"), e.getMessage());
    }

    @Test
    void aTruncatedFileStopsTheNode() throws IOException {
        SnapshotFile.write(dir, new Snapshot(10, 1, bytes("state")));
        Path file = dir.resolve(SnapshotFile.FILE_NAME);
        byte[] content = Files.readAllBytes(file);
        Files.write(file, Arrays.copyOf(content, content.length - 3));
        assertThrows(IOException.class, () -> SnapshotFile.load(dir));

        Files.write(file, new byte[] {1, 2, 3});
        assertThrows(IOException.class, () -> SnapshotFile.load(dir));
    }

    @Test
    void wrongMagicVersionOrLengthStopsTheNodeEvenWithAValidChecksum() throws IOException {
        assertRefused(file(0x12345678, SnapshotFile.VERSION, 1, 1, bytes("x"), 1), "not a RaftKV snapshot");
        assertRefused(file(SnapshotFile.MAGIC, (byte) 2, 1, 1, bytes("x"), 1), "unsupported version 2");
        assertRefused(file(SnapshotFile.MAGIC, SnapshotFile.VERSION, 1, 1, bytes("xy"), 1), "does not match");
        assertRefused(file(SnapshotFile.MAGIC, SnapshotFile.VERSION, 5, 0, new byte[0], 0), "term 0");
    }

    @Test
    void theSnapshotRecordCopiesItsData() {
        byte[] data = bytes("abc");
        Snapshot snapshot = new Snapshot(1, 1, data);
        data[0] = 'X';
        snapshot.data()[1] = 'Y';
        assertArrayEquals(bytes("abc"), snapshot.data());
        assertEquals(3, snapshot.size());
    }

    @Test
    void theSnapshotRecordRefusesImpossibleIndexesAndTerms() {
        assertThrows(IllegalArgumentException.class, () -> new Snapshot(-1, 0, new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new Snapshot(1, -1, new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new Snapshot(3, 0, new byte[0]));
        assertThrows(IllegalArgumentException.class, () -> new Snapshot(0, 2, new byte[0]));
        assertThrows(NullPointerException.class, () -> new Snapshot(1, 1, null));
    }

    private void assertRefused(byte[] content, String reason) throws IOException {
        Files.write(dir.resolve(SnapshotFile.FILE_NAME), content);
        IOException e = assertThrows(IOException.class, () -> SnapshotFile.load(dir));
        assertTrue(e.getMessage().contains(reason), e.getMessage());
    }

    /** A file with a correct checksum over whatever header and data are given. */
    private static byte[] file(int magic, byte version, long index, long term, byte[] data, int declaredLength) {
        ByteBuffer buf = ByteBuffer.allocate(SnapshotFile.HEADER_BYTES + data.length + Integer.BYTES)
                .putInt(magic).put(version).putLong(index).putLong(term).putInt(declaredLength).put(data);
        CRC32 crc = new CRC32();
        crc.update(buf.array(), 0, buf.position());
        return buf.putInt((int) crc.getValue()).array();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
