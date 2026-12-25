package io.github.ncitakovic.raftkv.log;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Keeps a second process out of a data directory. Two nodes writing the same log and the same vote
 * would destroy both.
 *
 * <p>This is a lock of the operating system on the file {@value #FILE_NAME}, not the existence of the
 * file: it ends with the process, however that dies, so a crash never leaves a directory locked. The
 * empty file stays; deleting it would let two processes lock two different files of that name.
 */
public final class DataDirLock implements Closeable {

    static final String FILE_NAME = "lock";

    private final FileChannel channel;

    private DataDirLock(FileChannel channel) {
        this.channel = channel;
    }

    /**
     * Locks {@code dir}, creating it if needed.
     *
     * @throws IOException if another node, in this process or another one, holds the lock
     */
    public static DataDirLock acquire(Path dir) throws IOException {
        Files.createDirectories(dir);
        FileChannel channel = FileChannel.open(dir.resolve(FILE_NAME), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        try {
            FileLock lock = channel.tryLock();
            if (lock != null) {
                return new DataDirLock(channel);
            }
        } catch (OverlappingFileLockException e) {
            // Held by this very process: reported like any other holder.
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
        channel.close();
        throw new IOException("Data directory " + dir.toAbsolutePath() + " is in use by another node");
    }

    /** Releases the lock. */
    @Override
    public void close() throws IOException {
        channel.close();
    }
}
