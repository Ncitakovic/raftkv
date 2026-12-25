package io.github.ncitakovic.raftkv.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RaftLogTest {

    @TempDir
    Path dir;

    private Path file() {
        return dir.resolve("raft-log");
    }

    // ---- basics ----

    @Test
    void newLogIsEmptyAndHasOnlyAHeader() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(0, log.lastIndex());
            assertEquals(0, log.lastTerm());
            assertEquals(0, log.termAt(0));
        }
        assertEquals(RaftLog.FILE_HEADER_BYTES, Files.size(file()));
    }

    @Test
    void appendAssignsConsecutiveIndexesAndKeepsTerms() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(1, log.append(1, Command.noop()));
            assertEquals(2, log.append(1, Command.put("a", bytes("1"))));
            assertEquals(3, log.append(3, Command.delete("a")));
            assertEquals(3, log.lastIndex());
            assertEquals(3, log.lastTerm());
            assertEquals(1, log.termAt(2));
            assertEquals(new LogEntry(2, 1, Command.put("a", bytes("1"))), log.entry(2));
        }
    }

    @Test
    void reopenRecoversEntriesWithTheirTerms() throws IOException {
        List<LogEntry> written = List.of(
                new LogEntry(1, 1, Command.noop()),
                new LogEntry(2, 1, Command.put("a", bytes("1"))),
                new LogEntry(3, 2, Command.noop()),
                new LogEntry(4, 2, Command.delete("a")));
        try (RaftLog log = RaftLog.open(file())) {
            log.append(written);
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(written, log.entriesFrom(1, 100));
            assertEquals(2, log.lastTerm());
            assertEquals(5, log.append(2, Command.put("b", bytes("2"))));
        }
    }

    @Test
    void termAtAndEntryRejectIndexesWithoutAnEntry() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.noop());
            assertThrows(IndexOutOfBoundsException.class, () -> log.termAt(2));
            assertThrows(IndexOutOfBoundsException.class, () -> log.termAt(-1));
            assertThrows(IndexOutOfBoundsException.class, () -> log.entry(0));
        }
    }

    @Test
    void entriesFromReturnsAtMostTheRequestedNumber() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            for (int i = 0; i < 5; i++) {
                log.append(1, Command.put("k" + i, bytes("v")));
            }
            assertEquals(List.of(log.entry(2), log.entry(3)), log.entriesFrom(2, 2));
            assertEquals(List.of(log.entry(5)), log.entriesFrom(5, 10));
            assertTrue(log.entriesFrom(6, 10).isEmpty());
            assertThrows(IndexOutOfBoundsException.class, () -> log.entriesFrom(7, 10));
            assertThrows(IndexOutOfBoundsException.class, () -> log.entriesFrom(0, 10));
        }
    }

    // ---- appends must continue the log ----

    @Test
    void appendRejectsAGapAndChangesNothing() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.noop());
            long sizeBefore = Files.size(file());
            assertThrows(IllegalArgumentException.class,
                    () -> log.append(List.of(new LogEntry(3, 1, Command.noop()))));
            assertThrows(IllegalArgumentException.class, () -> log.append(List.of(
                    new LogEntry(2, 1, Command.noop()),
                    new LogEntry(4, 1, Command.noop()))));
            assertEquals(1, log.lastIndex());
            assertEquals(sizeBefore, Files.size(file()));
        }
    }

    @Test
    void appendRejectsATermThatGoesBackwards() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(3, Command.noop());
            assertThrows(IllegalArgumentException.class, () -> log.append(2, Command.noop()));
            assertEquals(1, log.lastIndex());
        }
    }

    @Test
    void appendRejectsAnOversizedRecordAndChangesNothing() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            byte[] huge = new byte[RaftLog.MAX_RECORD_BYTES];
            assertThrows(IllegalArgumentException.class, () -> log.append(1, Command.put("k", huge)));
            assertEquals(0, log.lastIndex());
            assertEquals(RaftLog.FILE_HEADER_BYTES, Files.size(file()));
        }
    }

    // ---- truncateFrom ----

    @Test
    void truncateFromDeletesTheSuffixInMemoryAndOnDisk() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.put("a", bytes("1")));
            log.append(1, Command.put("b", bytes("2")));
            log.append(2, Command.put("c", bytes("3")));
            log.truncateFrom(2);
            assertEquals(1, log.lastIndex());
            assertEquals(1, log.lastTerm());
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(List.of(new LogEntry(1, 1, Command.put("a", bytes("1")))), log.entriesFrom(1, 10));
        }
    }

    @Test
    void conflictingSuffixIsReplacedByTheLeadersEntries() throws IOException {
        // A follower holds entries 2-3 from a deposed leader of term 1; the new leader (term 2) has others.
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.put("a", bytes("1")));
            log.append(1, Command.put("old", bytes("x")));
            log.append(1, Command.put("old", bytes("y")));
            log.truncateFrom(2);
            log.append(List.of(
                    new LogEntry(2, 2, Command.noop()),
                    new LogEntry(3, 2, Command.put("new", bytes("z")))));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(List.of(
                    new LogEntry(1, 1, Command.put("a", bytes("1"))),
                    new LogEntry(2, 2, Command.noop()),
                    new LogEntry(3, 2, Command.put("new", bytes("z")))), log.entriesFrom(1, 10));
        }
    }

    @Test
    void truncateFromTheWholeLogLeavesItEmpty() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.noop());
            log.append(1, Command.noop());
            log.truncateFrom(1);
            assertEquals(0, log.lastIndex());
            assertEquals(0, log.lastTerm());
            assertEquals(1, log.append(2, Command.noop()));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(List.of(new LogEntry(1, 2, Command.noop())), log.entriesFrom(1, 10));
        }
    }

    @Test
    void truncateFromJustPastTheEndChangesNothingAndOtherIndexesAreRejected() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.noop());
            long sizeBefore = Files.size(file());
            log.truncateFrom(2);
            assertEquals(1, log.lastIndex());
            assertEquals(sizeBefore, Files.size(file()));
            assertThrows(IndexOutOfBoundsException.class, () -> log.truncateFrom(0));
            assertThrows(IndexOutOfBoundsException.class, () -> log.truncateFrom(3));
        }
    }

    @Test
    void crashBetweenTruncateAndAppendLeavesTheShorterLog() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.put("a", bytes("1")));
            log.append(1, Command.put("b", bytes("2")));
            log.truncateFrom(2);
            // The process dies here, before the leader's entries are appended.
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(1, log.lastIndex());
            assertEquals(2, log.append(2, Command.put("c", bytes("3"))));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(new LogEntry(2, 2, Command.put("c", bytes("3"))), log.entry(2));
        }
    }

    // ---- crash damage ----

    @Test
    void tornRecordAfterATruncateIsDroppedOnOpen() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.put("a", bytes("1")));
            log.append(1, Command.put("b", bytes("2")));
            log.truncateFrom(2);
            log.append(2, Command.put("c", bytes("3")));
        }
        long intactSize = Files.size(file());
        // A crash during the next append: a header promising 100 bytes, followed by only 3.
        appendRaw(ByteBuffer.allocate(11).putInt(100).putInt(0).put(new byte[] {1, 2, 3}).array());

        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(2, log.lastIndex());
            assertEquals(2, log.lastTerm());
            assertEquals(intactSize, Files.size(file()));
            assertEquals(3, log.append(2, Command.put("d", bytes("4"))));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(3, log.lastIndex());
        }
    }

    @Test
    void recordWithABadChecksumAtTheEndIsDropped() throws IOException {
        LogEntry first = new LogEntry(1, 1, Command.put("a", bytes("1")));
        try (RaftLog log = RaftLog.open(file())) {
            log.append(List.of(first, new LogEntry(2, 1, Command.put("b", bytes("2")))));
        }
        flipByte(Files.size(file()) - 1);

        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(List.of(first), log.entriesFrom(1, 10));
            assertEquals(RaftLog.FILE_HEADER_BYTES + RaftLog.record(first).length, Files.size(file()));
        }
    }

    @Test
    void incompleteHeaderStartsAnEmptyLog() throws IOException {
        Files.write(file(), new byte[] {0x52, 0x4C});
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(0, log.lastIndex());
            assertEquals(1, log.append(1, Command.noop()));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(1, log.lastIndex());
        }
    }

    /** One fsync covers a batch, so a power failure may lose a sector of it and keep the later ones. */
    @Test
    void batchThatLostASectorIsDroppedEvenIfLaterRecordsAreIntact() throws IOException {
        LogEntry first = new LogEntry(1, 1, Command.put("a", bytes("1")));
        byte[] value = new byte[2000];
        Arrays.fill(value, (byte) 'x');
        long batchStart;
        try (RaftLog log = RaftLog.open(file())) {
            log.append(List.of(first));
            batchStart = Files.size(file());
            log.append(List.of(
                    new LogEntry(2, 1, Command.put("b", value)),
                    new LogEntry(3, 1, Command.put("c", value))));
        }
        long lostSector = (batchStart / 512 + 1) * 512; // inside entry 2
        try (RandomAccessFile raf = new RandomAccessFile(file().toFile(), "rw")) {
            raf.seek(lostSector);
            raf.write(new byte[512]);
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(List.of(first), log.entriesFrom(1, 10));
            assertEquals(batchStart, Files.size(file()));
        }
    }

    /**
     * Records found on open may be only in the OS cache: a process killed between write and fsync
     * leaves them there. The node reports them as stored, so they must be forced to disk first.
     */
    @Test
    void recordsFoundOnOpenAreForcedToDisk() throws IOException {
        writeLogFile(new LogEntry(1, 1, Command.noop()));
        ForceCountingChannel channel = new ForceCountingChannel(
                FileChannel.open(file(), StandardOpenOption.READ, StandardOpenOption.WRITE));
        try (RaftLog log = RaftLog.open(file(), channel)) {
            assertEquals(1, log.lastIndex());
            assertEquals(1, channel.forces);
        }
    }

    // ---- damage that is not a torn write: refuse to open, leave the file alone ----

    @Test
    void fileThatIsNotARaftLogIsRefusedAndLeftUntouched() throws IOException {
        // For example the milestone-1 log, which starts with a record length.
        Files.write(file(), ByteBuffer.allocate(16).putInt(8).putInt(0x1234_5678).putLong(1).array());
        byte[] before = Files.readAllBytes(file());
        IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("not a RaftKV Raft log"), e.getMessage());
        assertArrayEquals(before, Files.readAllBytes(file()));
    }

    /** Entry 3 was written after entry 2 was fsync'd, so entry 2 was acknowledged: cutting would lose it. */
    @Test
    void damageBeforeAnIntactRecordIsRefusedAndTheFileLeftUntouched() throws IOException {
        long second;
        try (RaftLog log = RaftLog.open(file())) {
            log.append(1, Command.put("a", bytes("1")));
            second = Files.size(file());
            log.append(1, Command.put("b", bytes("2")));
            log.append(1, Command.put("c", bytes("3")));
        }
        byte[] good = Files.readAllBytes(file());
        // In turn: the record's length, its checksum, and its payload.
        for (int offset : new int[] {0, 3, 4, 20}) {
            Files.write(file(), good);
            flipByte(second + offset);
            byte[] damaged = Files.readAllBytes(file());
            IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()).close(), "offset " + offset);
            assertTrue(e.getMessage().contains("damaged"), e.getMessage());
            assertArrayEquals(damaged, Files.readAllBytes(file()));
        }
    }

    /** The last bytes of a sector may be the start of a record's length, which is zeros in any record. */
    @Test
    void damagedRecordThatStartsJustBeforeASectorBoundaryIsNotTakenForALostSector() throws IOException {
        for (int before = 1; before <= 3; before++) {
            Files.deleteIfExists(file());
            long second;
            try (RaftLog log = RaftLog.open(file())) {
                log.append(1, Command.put("a", new byte[0]));
                int padding = Math.toIntExact(512 - before - Files.size(file()));
                log.truncateFrom(1);
                log.append(1, Command.put("a", new byte[padding]));
                second = Files.size(file());
                assertEquals(512 - before, second);
                log.append(1, Command.put("b", bytes("2")));
                log.append(1, Command.put("c", bytes("3")));
            }
            flipByte(second + 20);
            byte[] damaged = Files.readAllBytes(file());
            assertThrows(IOException.class, () -> RaftLog.open(file()).close(), before + " bytes before the boundary");
            assertArrayEquals(damaged, Files.readAllBytes(file()));
        }
    }

    @Test
    void unknownVersionIsRefused() throws IOException {
        Files.write(file(), ByteBuffer.allocate(RaftLog.FILE_HEADER_BYTES).putInt(RaftLog.MAGIC).put((byte) 9).array());
        IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("version 9"), e.getMessage());
    }

    @Test
    void indexGapOnDiskIsRefused() throws IOException {
        writeLogFile(new LogEntry(1, 1, Command.noop()), new LogEntry(3, 1, Command.noop()));
        IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("index gap"), e.getMessage());
    }

    @Test
    void termGoingBackwardsOnDiskIsRefused() throws IOException {
        writeLogFile(new LogEntry(1, 2, Command.noop()), new LogEntry(2, 1, Command.noop()));
        IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("term goes backwards"), e.getMessage());
    }

    // ---- compaction (milestone 6) ----

    @Test
    void compactionDeletesThePrefixAndKeepsTheTail() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 1, 1, 2, 2, 3));
            log.compactUpTo(4, 2);

            assertEquals(4, log.baseIndex());
            assertEquals(2, log.baseTerm());
            assertEquals(6, log.lastIndex());
            assertEquals(3, log.lastTerm());
            assertEquals(2, log.termAt(4));
            assertEquals(2, log.termAt(5));
            assertEquals(entries(1, 1, 1, 2, 2, 3).subList(4, 6), log.entriesFrom(5, 10));
            assertThrows(IndexOutOfBoundsException.class, () -> log.entry(4));
            assertThrows(IndexOutOfBoundsException.class, () -> log.termAt(3));
            assertThrows(IndexOutOfBoundsException.class, () -> log.entriesFrom(4, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> log.truncateFrom(4));
        }
        assertFalse(Files.exists(dir.resolve("raft-log" + RaftLog.TMP_SUFFIX)));
    }

    @Test
    void aCompactedLogSurvivesARestartAndKeepsGrowing() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 1, 2, 2));
            log.compactUpTo(3, 2);
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(3, log.baseIndex());
            assertEquals(2, log.baseTerm());
            assertEquals(4, log.lastIndex());
            assertEquals(5, log.append(3, Command.put("k", bytes("v"))));
            log.truncateFrom(5);
            assertEquals(5, log.append(4, Command.noop()));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(5, log.lastIndex());
            assertEquals(4, log.lastTerm());
            assertEquals(entries(1, 1, 2, 2).get(3), log.entry(4));
        }
    }

    @Test
    void compactingEverythingLeavesOnlyTheBase() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 2, 2));
            log.compactUpTo(3, 2);
            assertEquals(3, log.lastIndex());
            assertEquals(2, log.lastTerm());
            assertEquals(List.of(), log.entriesFrom(4, 10));
        }
        assertEquals(RaftLog.FILE_HEADER_BYTES, Files.size(file()));
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(3, log.lastIndex());
            assertEquals(2, log.lastTerm());
            log.append(List.of(new LogEntry(4, 2, Command.noop())));
            assertThrows(IllegalArgumentException.class, () -> log.append(List.of(new LogEntry(5, 1, Command.noop()))));
        }
    }

    @Test
    void compactionChecksIndexAndTermAndIgnoresWhatIsAlreadyCompacted() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 1, 2));
            assertThrows(IllegalArgumentException.class, () -> log.compactUpTo(4, 2));
            assertThrows(IllegalArgumentException.class, () -> log.compactUpTo(2, 2));
            log.compactUpTo(2, 1);
            log.compactUpTo(1, 1); // below the base: nothing to do
            log.compactUpTo(2, 1);
            assertEquals(2, log.baseIndex());
            assertEquals(3, log.lastIndex());
        }
    }

    @Test
    void resetDeletesEverythingAndStartsAfterTheGivenIndex() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 1, 2));
            log.resetTo(10, 4);
            assertEquals(10, log.baseIndex());
            assertEquals(10, log.lastIndex());
            assertEquals(4, log.lastTerm());
            assertEquals(11, log.append(4, Command.noop()));
            assertThrows(IllegalArgumentException.class, () -> log.resetTo(5, 0));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(10, log.baseIndex());
            assertEquals(11, log.lastIndex());
        }
    }

    /** A crash during compaction, before the rename: the old, longer log is still the truth. */
    @Test
    void anUnfinishedCompactionIsDiscarded() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 1, 2));
        }
        Files.write(dir.resolve("raft-log" + RaftLog.TMP_SUFFIX), bytes("half a log"));
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(0, log.baseIndex());
            assertEquals(3, log.lastIndex());
        }
        assertFalse(Files.exists(dir.resolve("raft-log" + RaftLog.TMP_SUFFIX)));
    }

    @Test
    void tornTailAfterACompactedPrefixIsCut() throws IOException {
        try (RaftLog log = RaftLog.open(file())) {
            log.append(entries(1, 1, 2, 2));
            log.compactUpTo(2, 1);
        }
        long fullSize = Files.size(file());
        try (RandomAccessFile raf = new RandomAccessFile(file().toFile(), "rw")) {
            raf.setLength(fullSize - 3);
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(2, log.baseIndex());
            assertEquals(3, log.lastIndex());
        }
    }

    @Test
    void aVersionOneLogOpensWithBaseZeroAndIsRewrittenAsVersionTwo() throws IOException {
        Files.write(file(), ByteBuffer.allocate(RaftLog.V1_HEADER_BYTES).putInt(RaftLog.MAGIC).put(RaftLog.VERSION_1).array());
        for (LogEntry entry : entries(1, 1, 2)) {
            appendRaw(RaftLog.record(entry));
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(0, log.baseIndex());
            assertEquals(3, log.lastIndex());
            assertEquals(4, log.append(2, Command.noop())); // still appended in place
        }
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(4, log.lastIndex());
            log.compactUpTo(1, 1);
        }
        assertEquals(RaftLog.VERSION, Files.readAllBytes(file())[Integer.BYTES]);
        try (RaftLog log = RaftLog.open(file())) {
            assertEquals(1, log.baseIndex());
            assertEquals(List.of(entries(1, 1, 2).get(1), entries(1, 1, 2).get(2), new LogEntry(4, 2, Command.noop())),
                    log.entriesFrom(2, 10));
        }
    }

    @Test
    void anImpossibleBaseOnDiskIsRefused() throws IOException {
        Files.write(file(), ByteBuffer.allocate(RaftLog.FILE_HEADER_BYTES)
                .putInt(RaftLog.MAGIC).put(RaftLog.VERSION).putLong(5).putLong(0).array());
        IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("Invalid base"), e.getMessage());
    }

    @Test
    void recordsAfterTheBaseMustContinueIt() throws IOException {
        Files.write(file(), ByteBuffer.allocate(RaftLog.FILE_HEADER_BYTES)
                .putInt(RaftLog.MAGIC).put(RaftLog.VERSION).putLong(5).putLong(3).array());
        appendRaw(RaftLog.record(new LogEntry(7, 3, Command.noop())));
        IOException e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("index gap"), e.getMessage());

        Files.write(file(), ByteBuffer.allocate(RaftLog.FILE_HEADER_BYTES)
                .putInt(RaftLog.MAGIC).put(RaftLog.VERSION).putLong(5).putLong(3).array());
        appendRaw(RaftLog.record(new LogEntry(6, 2, Command.noop())));
        e = assertThrows(IOException.class, () -> RaftLog.open(file()));
        assertTrue(e.getMessage().contains("term goes backwards"), e.getMessage());
    }

    // ---- helpers ----

    /** Entries at indexes 1, 2, ... with the given terms; each a distinct PUT. */
    private static List<LogEntry> entries(long... terms) {
        List<LogEntry> out = new ArrayList<>();
        for (int i = 0; i < terms.length; i++) {
            out.add(new LogEntry(i + 1, terms[i], Command.put("k" + (i + 1), bytes("v" + (i + 1)))));
        }
        return out;
    }

    /** Writes a header and the given records directly, bypassing RaftLog's checks. */
    private void writeLogFile(LogEntry... entries) throws IOException {
        Files.write(file(), ByteBuffer.allocate(RaftLog.FILE_HEADER_BYTES).putInt(RaftLog.MAGIC).put(RaftLog.VERSION).array());
        for (LogEntry entry : entries) {
            appendRaw(RaftLog.record(entry));
        }
    }

    private void appendRaw(byte[] data) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file().toFile(), "rw")) {
            raf.seek(raf.length());
            raf.write(data);
        }
    }

    private void flipByte(long position) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file().toFile(), "rw")) {
            raf.seek(position);
            int b = raf.read();
            raf.seek(position);
            raf.write(b ^ 0xFF);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Passes everything to a real channel and counts the fsyncs. */
    private static final class ForceCountingChannel extends FileChannel {
        private final FileChannel real;
        int forces;

        ForceCountingChannel(FileChannel real) {
            this.real = real;
        }

        @Override
        public void force(boolean metaData) throws IOException {
            forces++;
            real.force(metaData);
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            return real.read(dst);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
            return real.read(dsts, offset, length);
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            return real.read(dst, position);
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            return real.write(src);
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            return real.write(srcs, offset, length);
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            return real.write(src, position);
        }

        @Override
        public long position() throws IOException {
            return real.position();
        }

        @Override
        public FileChannel position(long newPosition) throws IOException {
            real.position(newPosition);
            return this;
        }

        @Override
        public long size() throws IOException {
            return real.size();
        }

        @Override
        public FileChannel truncate(long size) throws IOException {
            real.truncate(size);
            return this;
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
            return real.transferTo(position, count, target);
        }

        @Override
        public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException {
            return real.transferFrom(src, position, count);
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            return real.map(mode, position, size);
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) throws IOException {
            return real.lock(position, size, shared);
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) throws IOException {
            return real.tryLock(position, size, shared);
        }

        @Override
        protected void implCloseChannel() throws IOException {
            real.close();
        }
    }
}
