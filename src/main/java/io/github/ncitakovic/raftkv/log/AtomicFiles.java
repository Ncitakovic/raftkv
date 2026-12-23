package io.github.ncitakovic.raftkv.log;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Replacing a file all-or-nothing: the new content is written to a temporary file and fsync'd by
 * the caller, then {@link #moveIntoPlace} renames it over the target. At any moment the disk holds
 * either the complete old file or the complete new one.
 */
public final class AtomicFiles {

    private static final Logger log = LoggerFactory.getLogger(AtomicFiles.class);

    private AtomicFiles() {}

    /**
     * Atomically renames {@code tmp} (already fsync'd) over {@code target}, then fsyncs the directory
     * so the rename itself survives a crash.
     *
     * @throws IOException if the rename fails or the file system cannot rename atomically
     */
    public static void moveIntoPlace(Path tmp, Path target) throws IOException {
        try {
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            throw new IOException("File system does not support atomic rename: " + target.toAbsolutePath().getParent(), e);
        }
        fsyncDirectory(target.toAbsolutePath().getParent());
    }

    /**
     * Makes a rename durable. On Linux a rename lives in the directory entry, which has its own
     * fsync. Windows does not allow opening a directory this way; there NTFS journals the rename.
     */
    static void fsyncDirectory(Path dir) {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException e) {
            log.debug("Directory fsync not supported on this platform: {}", e.toString());
        }
    }
}
