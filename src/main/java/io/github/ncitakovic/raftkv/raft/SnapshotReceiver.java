package io.github.ncitakovic.raftkv.raft;

import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.log.Snapshot;
import java.io.ByteArrayOutputStream;
import java.util.Optional;

/**
 * A follower's side of {@code InstallSnapshot}: puts the chunks of one snapshot back together.
 *
 * <ul>
 *   <li>A chunk at offset 0 starts a snapshot, dropping any partial one.
 *   <li>Any other chunk is accepted only if it belongs to the snapshot being received (same
 *       {@code last_included_index} and {@code last_included_term}) and starts exactly at the bytes
 *       held so far. Otherwise nothing changes and the caller tells the leader which offset to send
 *       ({@link #expectedOffset}): a lost, repeated or reordered chunk costs a resend, never a broken
 *       snapshot.
 *   <li>The chunk marked {@code done} completes it.
 * </ul>
 *
 * <p>Two snapshots with the same index and term hold the same bytes, even from different leaders:
 * they are the same committed state, and {@code KvStateMachine} encodes equal states equally. So a
 * new leader may continue a snapshot an old one started.
 *
 * <p>Not thread-safe: used only on the Raft thread.
 */
final class SnapshotReceiver {

    private long index = -1;
    private long term = -1;
    private ByteArrayOutputStream received;

    /**
     * Takes one chunk.
     *
     * @return the whole snapshot once its last chunk has arrived; empty otherwise
     */
    Optional<Snapshot> accept(InstallSnapshotRequest request) {
        long offset = request.getOffset();
        boolean same = received != null && index == request.getLastIncludedIndex() && term == request.getLastIncludedTerm();
        if (offset == 0) {
            index = request.getLastIncludedIndex();
            term = request.getLastIncludedTerm();
            received = new ByteArrayOutputStream();
        } else if (!same || offset != received.size()) {
            return Optional.empty();
        }
        if ((long) received.size() + request.getData().size() > Integer.MAX_VALUE - 64) {
            clear(); // larger than one snapshot can be
            return Optional.empty();
        }
        received.writeBytes(request.getData().toByteArray());
        if (!request.getDone()) {
            return Optional.empty();
        }
        Snapshot snapshot = new Snapshot(index, term, received.toByteArray());
        clear();
        return Optional.of(snapshot);
    }

    /** The offset of the next chunk wanted for the snapshot of {@code request}: 0 if it is not the one held. */
    long expectedOffset(InstallSnapshotRequest request) {
        boolean same = received != null && index == request.getLastIncludedIndex() && term == request.getLastIncludedTerm();
        return same ? received.size() : 0;
    }

    void clear() {
        index = -1;
        term = -1;
        received = null;
    }
}
