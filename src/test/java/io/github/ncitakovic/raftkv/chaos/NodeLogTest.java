package io.github.ncitakovic.raftkv.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@link NodeLog} and {@link ChaosChecks#logsDisagree}: comparing logs compacted at different points. */
class NodeLogTest {

    @TempDir
    Path dir;

    @Test
    void readsACompactedLogFromItsBase() throws Exception {
        Path file = dir.resolve("raft-log");
        try (RaftLog log = RaftLog.open(file)) {
            for (int i = 1; i <= 6; i++) {
                log.append(i <= 3 ? 1 : 2, Command.noop());
            }
            log.compactUpTo(4, 2);
        }

        NodeLog read = NodeLog.read(file);

        assertEquals(4, read.baseIndex());
        assertEquals(2, read.baseTerm());
        assertEquals(List.of(entry(5, 2), entry(6, 2)), read.entries());
        assertEquals(6, read.lastIndex());
        assertEquals(2, read.termAt(4));
        assertEquals(2, read.termAt(6));
        assertThrows(IllegalArgumentException.class, () -> read.termAt(3));
        assertThrows(IllegalArgumentException.class, () -> read.termAt(7));
    }

    @Test
    void logsCompactedAtDifferentPointsAgree() {
        assertEquals(Optional.empty(), ChaosChecks.logsDisagree(logs(
                "a", log(0, 0, 1, 1, 2, 2, 2),
                "b", log(3, 2, 2, 2),
                "c", log(5, 2))));
    }

    @Test
    void uncompactedLogsAgreeWhenEqual() {
        assertEquals(Optional.empty(), ChaosChecks.logsDisagree(logs("a", log(0, 0, 1, 1), "b", log(0, 0, 1, 1))));
    }

    @Test
    void differentLastIndexesDisagree() {
        Optional<String> d = ChaosChecks.logsDisagree(logs("a", log(2, 1, 1), "b", log(2, 1, 1, 1)));
        assertTrue(d.orElseThrow().startsWith("last indexes differ"), d.get());
    }

    @Test
    void differentEntriesAfterTheHighestBaseDisagree() {
        Optional<String> d = ChaosChecks.logsDisagree(logs("a", log(0, 0, 1, 1, 2), "b", log(2, 1, 3)));
        assertTrue(d.orElseThrow().startsWith("entries after 2 differ"), d.get());
    }

    @Test
    void anEntryAtTheHighestBaseWithAnotherTermDisagrees() {
        Optional<String> d = ChaosChecks.logsDisagree(logs("a", log(0, 0, 1, 1, 3), "b", log(2, 2, 3)));
        assertTrue(d.orElseThrow().startsWith("a has term 1 at 2"), d.get());
    }

    // ---- helpers ----

    /** A log with the given base and entries of the given terms after it. */
    private static NodeLog log(long base, long baseTerm, long... terms) {
        List<LogEntry> entries = new ArrayList<>();
        for (int i = 0; i < terms.length; i++) {
            entries.add(entry(base + 1 + i, terms[i]));
        }
        return new NodeLog(base, baseTerm, entries);
    }

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, Command.noop());
    }

    private static Map<String, NodeLog> logs(Object... idsAndLogs) {
        Map<String, NodeLog> logs = new LinkedHashMap<>();
        for (int i = 0; i < idsAndLogs.length; i += 2) {
            logs.put((String) idsAndLogs[i], (NodeLog) idsAndLogs[i + 1]);
        }
        return logs;
    }
}
