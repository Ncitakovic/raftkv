package io.github.ncitakovic.raftkv.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AtomicFilesTest {

    @TempDir
    Path dir;

    /** Also runs the directory fsync, which must succeed (Linux) or be skipped (Windows). */
    @Test
    void replacesTheTargetWithTheTemporaryFile() throws IOException {
        Path target = Files.write(dir.resolve("state"), new byte[] {1});
        Path tmp = Files.write(dir.resolve("state.tmp"), new byte[] {2, 3});

        AtomicFiles.moveIntoPlace(tmp, target);

        assertArrayEquals(new byte[] {2, 3}, Files.readAllBytes(target));
        assertFalse(Files.exists(tmp));
    }

    /** Swallowing the error would let a node answer an RPC with a vote whose rename is not durable. */
    @Test
    void aFailedDirectoryFsyncIsReportedToTheCaller() {
        assertThrows(IOException.class, () -> AtomicFiles.fsyncDirectory(dir.resolve("missing")));
    }
}
