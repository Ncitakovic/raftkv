package io.github.ncitakovic.raftkv.raft;

import io.github.ncitakovic.raftkv.log.Snapshot;
import io.github.ncitakovic.raftkv.log.SnapshotFile;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/** Where a node keeps its latest snapshot. */
public interface SnapshotStore {

    /** The latest snapshot saved, or empty if there is none. */
    Optional<Snapshot> load() throws IOException;

    /** Saves {@code snapshot} in place of the previous one; returns once it is durable. */
    void save(Snapshot snapshot) throws IOException;

    /** The snapshot file in {@code dir} ({@link SnapshotFile}). */
    static SnapshotStore inDirectory(Path dir) {
        Objects.requireNonNull(dir, "dir");
        return new SnapshotStore() {
            @Override
            public Optional<Snapshot> load() throws IOException {
                return SnapshotFile.load(dir);
            }

            @Override
            public void save(Snapshot snapshot) throws IOException {
                SnapshotFile.write(dir, snapshot);
            }
        };
    }

    /** For a node that never takes snapshots: always empty, and saving is refused. */
    SnapshotStore NONE = new SnapshotStore() {
        @Override
        public Optional<Snapshot> load() {
            return Optional.empty();
        }

        @Override
        public void save(Snapshot snapshot) throws IOException {
            throw new IOException("This node has no snapshot store");
        }
    };
}
