package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.CommandType;
import io.github.ncitakovic.raftkv.api.v1.Entry;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AppendEntriesHandlerTest {

    @TempDir
    Path dir;

    private RaftLog log;
    private AppendEntriesHandler handler;

    @BeforeEach
    void open() throws IOException {
        log = RaftLog.open(dir.resolve("raft-log"));
        handler = new AppendEntriesHandler(log);
    }

    @AfterEach
    void close() throws IOException {
        log.close();
    }

    // ---- consistency check ----

    @Test
    void heartbeatOnAnEmptyLogSucceeds() throws IOException {
        AppendEntriesHandler.Result result = handler.handle(request(1, 0, 0, 0), 0);
        assertTrue(result.success());
        assertEquals(0, result.matchIndex());
        assertEquals(0, result.commitIndex());
    }

    @Test
    void entriesAfterAMatchingPrevAreStoredDurably() throws IOException {
        fill(1, 1);
        AppendEntriesHandler.Result result = handler.handle(request(2, 1, 1, 0, entry(1, "a"), entry(2, "b")), 0);

        assertTrue(result.success());
        assertEquals(3, result.matchIndex());
        assertEquals(List.of(1L, 1L, 2L), terms());
        log.close();
        log = RaftLog.open(dir.resolve("raft-log")); // on disk, not only in memory
        assertEquals(List.of(1L, 1L, 2L), terms());
    }

    @Test
    void logThatIsTooShortIsRejectedWithItsEndAsTheConflictIndex() throws IOException {
        fill(1, 1, 1);
        AppendEntriesHandler.Result result = handler.handle(request(2, 6, 2, 0, entry(2, "x")), 0);

        assertFalse(result.success());
        assertEquals(4, result.conflictIndex());
        assertEquals(3, log.lastIndex());
    }

    @Test
    void wrongTermAtPrevIsRejectedAndTheWholeConflictingTermIsSkipped() throws IOException {
        fill(1, 1, 2, 2, 2);
        AppendEntriesHandler.Result result = handler.handle(request(4, 5, 3, 0, entry(4, "x")), 0);

        assertFalse(result.success());
        assertEquals(3, result.conflictIndex()); // first index of term 2, not 5
        assertEquals(List.of(1L, 1L, 2L, 2L, 2L), terms());
    }

    @Test
    void wrongTermAtTheFirstEntryPointsToIndexOne() throws IOException {
        fill(2, 2);
        AppendEntriesHandler.Result result = handler.handle(request(3, 2, 3, 0), 0);
        assertFalse(result.success());
        assertEquals(1, result.conflictIndex());
    }

    // ---- conflicts ----

    @Test
    void conflictingSuffixIsDeletedAndReplacedByTheLeadersEntries() throws IOException {
        // Entries 3-4 came from a deposed leader of term 2; the leader of term 3 has others there.
        fill(1, 1, 2, 2);
        AppendEntriesHandler.Result result = handler.handle(request(3, 2, 1, 0, entry(3, "new")), 0);

        assertTrue(result.success());
        assertEquals(3, result.matchIndex());
        assertEquals(List.of(1L, 1L, 3L), terms());
        assertEquals(Command.put("k", bytes("new")), log.entry(3).command());
    }

    @Test
    void repeatedRequestKeepsTheEntriesAndAddsNoDuplicates() throws IOException {
        AppendEntriesRequest request = request(1, 0, 0, 0, entry(1, "a"), entry(1, "b"));
        handler.handle(request, 0);
        AppendEntriesHandler.Result again = handler.handle(request, 0);

        assertTrue(again.success());
        assertEquals(2, again.matchIndex());
        assertEquals(2, log.lastIndex());
    }

    @Test
    void delayedOlderRequestFromTheSameLeaderDeletesNothing() throws IOException {
        // The leader sent entries 2-3, then 2-5; the first request arrives last.
        fill(2, 2, 2, 2, 2);
        List<LogEntry> before = log.entriesFrom(1, 10);

        AppendEntriesHandler.Result result = handler.handle(
                request(2, 1, 2, 0, wire(log.entry(2)), wire(log.entry(3))), 0);

        assertTrue(result.success());
        assertEquals(3, result.matchIndex()); // what this request verified, not our last index
        assertEquals(before, log.entriesFrom(1, 10));
    }

    @Test
    void deletingACommittedEntryIsRefusedAndTheLogIsKept() throws IOException {
        fill(1, 1, 1);
        List<LogEntry> before = log.entriesFrom(1, 10);
        // A (buggy) leader of term 2 claims entry 2 has term 2, but entry 2 is committed here.
        assertThrows(IllegalStateException.class,
                () -> handler.handle(request(2, 1, 1, 0, entry(2, "x")), 2));
        assertEquals(before, log.entriesFrom(1, 10));
    }

    // ---- commit index ----

    @Test
    void commitIndexFollowsTheLeaderUpToTheLastNewEntry() throws IOException {
        AppendEntriesHandler.Result result = handler.handle(
                request(1, 0, 0, 5, entry(1, "a"), entry(1, "b")), 0);
        assertEquals(2, result.commitIndex()); // min(leaderCommit 5, last new entry 2)

        AppendEntriesHandler.Result next = handler.handle(request(1, 2, 1, 1), 0);
        assertEquals(1, next.commitIndex());
    }

    @Test
    void entriesPastTheVerifiedPrefixAreNotCommitted() throws IOException {
        // Entries 4-5 are leftovers from a deposed leader of term 1; the term-2 leader has verified up to 3.
        fill(1, 1, 1, 1, 1);
        AppendEntriesHandler.Result result = handler.handle(request(2, 3, 1, 5), 0);

        assertTrue(result.success());
        assertEquals(3, result.matchIndex());
        assertEquals(3, result.commitIndex());
    }

    @Test
    void commitIndexNeverGoesDown() throws IOException {
        fill(1, 1, 1);
        AppendEntriesHandler.Result result = handler.handle(request(1, 3, 1, 1), 3);
        assertEquals(3, result.commitIndex());

        AppendEntriesHandler.Result rejected = handler.handle(request(1, 9, 1, 1), 3);
        assertFalse(rejected.success());
        assertEquals(3, rejected.commitIndex());
    }

    // ---- malformed requests: rejected, log untouched ----

    @Test
    void entryWithoutACommandTypeIsRejected() throws IOException {
        fill(1);
        Entry bad = Entry.newBuilder().setTerm(1).setKey("k").build();
        assertMalformed(request(1, 1, 1, 0, entry(1, "ok"), bad));
    }

    @Test
    void entriesWhoseTermsGoDownAreRejected() throws IOException {
        fill(1);
        assertMalformed(request(3, 1, 1, 0, entry(3, "a"), entry(2, "b")));
        assertMalformed(request(3, 1, 2, 0, entry(1, "a")));
    }

    @Test
    void entryFromATermAfterTheLeadersOwnIsRejected() throws IOException {
        fill(1);
        assertMalformed(request(2, 1, 1, 0, entry(3, "a")));
    }

    @Test
    void prevTermForIndexZeroIsRejected() throws IOException {
        assertMalformed(request(1, 0, 1, 0, entry(1, "a")));
    }

    // ---- helpers ----

    private void assertMalformed(AppendEntriesRequest request) throws IOException {
        List<LogEntry> before = log.entriesFrom(1, 100);
        AppendEntriesHandler.Result result = handler.handle(request, 0);
        assertFalse(result.success());
        assertEquals(0, result.conflictIndex());
        assertEquals(before, log.entriesFrom(1, 100));
    }

    /** Appends one entry per term given, after the current end of the log. */
    // ---- below the snapshot base (milestone 6) ----

    @Test
    void aRequestStartingBelowTheBaseIsCheckedFromTheBase() throws IOException {
        fill(1, 1, 2, 2);
        log.compactUpTo(3, 2);

        AppendEntriesHandler.Result result = handler.handle(
                request(3, 1, 1, 5, entry(1, "v1"), entry(2, "v2"), entry(2, "v2"), entry(3, "new")), 3);

        assertTrue(result.success());
        assertEquals(5, result.matchIndex());
        assertEquals(5, result.commitIndex());
        assertEquals(5, log.lastIndex());
        assertEquals(3, log.termAt(5));
        assertEquals(3, log.baseIndex());
    }

    @Test
    void aRequestEntirelyBelowTheBaseSucceedsWithoutTouchingTheLog() throws IOException {
        fill(1, 1, 2, 2);
        log.compactUpTo(3, 2);

        AppendEntriesHandler.Result result = handler.handle(request(2, 0, 0, 2, entry(1, "v1"), entry(1, "v1")), 3);
        assertTrue(result.success());
        assertEquals(2, result.matchIndex());
        assertEquals(3, result.commitIndex(), "the commit index never goes down");

        AppendEntriesHandler.Result heartbeat = handler.handle(request(2, 1, 1, 1), 3);
        assertTrue(heartbeat.success());
        assertEquals(1, heartbeat.matchIndex());
        assertEquals(4, log.lastIndex());
    }

    @Test
    void aLeaderWithAnotherTermAtTheBaseContradictsACommittedEntry() throws IOException {
        fill(1, 1, 2);
        log.compactUpTo(3, 2);

        assertThrows(IllegalStateException.class,
                () -> handler.handle(request(3, 1, 1, 3, entry(1, "v1"), entry(3, "x")), 3));
        assertThrows(IllegalStateException.class, () -> handler.handle(request(3, 3, 1, 3), 3));
        assertEquals(3, log.lastIndex());
    }

    @Test
    void theConflictIndexNeverGoesBelowTheBase() throws IOException {
        fill(1, 1, 2, 2, 2);
        log.compactUpTo(3, 2);

        AppendEntriesHandler.Result result = handler.handle(request(3, 5, 3, 3), 3);
        assertFalse(result.success());
        assertEquals(4, result.conflictIndex());
    }

    private void fill(long... terms) throws IOException {
        for (long term : terms) {
            log.append(term, Command.put("k", bytes("v" + term)));
        }
    }

    private List<Long> terms() {
        List<Long> terms = new ArrayList<>();
        for (long i = 1; i <= log.lastIndex(); i++) {
            terms.add(log.termAt(i));
        }
        return terms;
    }

    private static AppendEntriesRequest request(long term, long prevIndex, long prevTerm, long leaderCommit,
            Entry... entries) {
        return AppendEntriesRequest.newBuilder()
                .setTerm(term).setLeaderId("leader")
                .setPrevLogIndex(prevIndex).setPrevLogTerm(prevTerm).setLeaderCommit(leaderCommit)
                .addAllEntries(List.of(entries))
                .build();
    }

    private static Entry entry(long term, String value) {
        return Entry.newBuilder().setTerm(term).setType(CommandType.COMMAND_TYPE_PUT).setKey("k")
                .setValue(com.google.protobuf.ByteString.copyFromUtf8(value)).build();
    }

    private static Entry wire(LogEntry entry) {
        return EntryCodec.toProto(entry);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
