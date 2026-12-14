package io.github.ncitakovic.raftkv.store;

import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.raft.Applied;
import io.github.ncitakovic.raftkv.raft.RaftNode;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * The key-value store on top of Raft: writes are proposed to the {@link RaftNode}, reads go through
 * ReadIndex and then read the {@link KvStateMachine} that the node applies committed entries to.
 */
public final class RaftKvStore implements KvStore {

    private final RaftNode node;
    private final KvStateMachine stateMachine;

    /** @param stateMachine the state machine {@code node} applies to */
    public RaftKvStore(RaftNode node, KvStateMachine stateMachine) {
        this.node = Objects.requireNonNull(node, "node");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
    }

    @Override
    public CompletableFuture<Applied> write(Command command) {
        return node.propose(command);
    }

    @Override
    public CompletableFuture<Optional<byte[]>> read(String key) {
        // readIndex completes on the Raft thread once the state machine has applied the read index,
        // so the map read here already holds every write acknowledged before this read.
        return node.readIndex().thenApply(index -> stateMachine.get(key));
    }
}
