package io.github.ncitakovic.raftkv.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DataDirLockTest {

    @TempDir
    Path dir;

    @Test
    void createsTheDirectoryAndRefusesASecondHolderUntilReleased() throws IOException {
        Path data = dir.resolve("data");
        try (DataDirLock first = DataDirLock.acquire(data)) {
            IOException e = assertThrows(IOException.class, () -> DataDirLock.acquire(data));
            assertTrue(e.getMessage().contains("in use"), e.getMessage());
        }
        DataDirLock.acquire(data).close();
    }

    @Test
    void aLeftoverLockFileDoesNotLockTheDirectory() throws IOException {
        Files.createFile(dir.resolve(DataDirLock.FILE_NAME));
        DataDirLock.acquire(dir).close();
    }

    @Test
    void anotherProcessIsRefused() throws Exception {
        try (DataDirLock held = DataDirLock.acquire(dir)) {
            assertEquals(3, acquireInAnotherProcess());
        }
        assertEquals(0, acquireInAnotherProcess());
    }

    private int acquireInAnotherProcess() throws Exception {
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx64m", "-cp", System.getProperty("java.class.path"), OtherProcess.class.getName(), dir.toString())
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the other process did not end");
            return process.exitValue();
        } finally {
            process.destroyForcibly();
        }
    }

    /** Exits with 0 if it got the lock, with 3 if the directory was in use. */
    static final class OtherProcess {
        public static void main(String[] args) {
            try {
                DataDirLock.acquire(Path.of(args[0])).close();
            } catch (IOException e) {
                System.exit(3);
            }
        }
    }
}
