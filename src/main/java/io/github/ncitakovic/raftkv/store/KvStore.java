package io.github.ncitakovic.raftkv.store;

import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.Applied;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** What the client API needs from the replicated store; lets {@code KeyValueService} be tested alone. */
public interface KvStore {

    /**
     * Writes {@code command} through the replicated log; completes once it is committed and applied.
     * Fails with the exceptions of {@link io.github.ncitakovic.raftkv.raft.RaftNode#propose}.
     */
    CompletableFuture<Applied> write(Command command);

    /**
     * A linearizable read: reflects every write acknowledged before it was called. Fails with the
     * exceptions of {@link io.github.ncitakovic.raftkv.raft.RaftNode#readIndex}.
     */
    CompletableFuture<Optional<byte[]>> read(String key);
}
