package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.log.Snapshot;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class SnapshotReceiverTest {

    private final SnapshotReceiver receiver = new SnapshotReceiver();

    @Test
    void chunksInOrderMakeTheSnapshot() {
        assertTrue(receiver.accept(chunk(10, 2, 0, "abc", false)).isEmpty());
        assertEquals(3, receiver.expectedOffset(chunk(10, 2, 0, "", false)));
        assertTrue(receiver.accept(chunk(10, 2, 3, "de", false)).isEmpty());

        Optional<Snapshot> done = receiver.accept(chunk(10, 2, 5, "f", true));

        assertEquals(Optional.of(new Snapshot(10, 2, "abcdef".getBytes())), done);
        assertEquals(0, receiver.expectedOffset(chunk(10, 2, 0, "", false)), "nothing held after completion");
    }

    @Test
    void aSingleChunkSnapshot() {
        Snapshot snapshot = receiver.accept(chunk(4, 1, 0, "xy", true)).orElseThrow();
        assertArrayEquals("xy".getBytes(), snapshot.data());
        assertEquals(4, snapshot.lastIncludedIndex());
    }

    @Test
    void aChunkAtTheWrongOffsetChangesNothing() {
        receiver.accept(chunk(10, 2, 0, "abc", false));
        assertTrue(receiver.accept(chunk(10, 2, 5, "zz", false)).isEmpty(), "a gap");
        assertTrue(receiver.accept(chunk(10, 2, 1, "zz", false)).isEmpty(), "an overlap");
        assertEquals(3, receiver.expectedOffset(chunk(10, 2, 9, "", false)));
        assertEquals("abcd", new String(receiver.accept(chunk(10, 2, 3, "d", true)).orElseThrow().data()));
    }

    @Test
    void aChunkOfAnotherSnapshotIsRefusedUnlessItStartsOne() {
        receiver.accept(chunk(10, 2, 0, "abc", false));
        assertTrue(receiver.accept(chunk(11, 2, 3, "d", true)).isEmpty());
        assertTrue(receiver.accept(chunk(10, 3, 3, "d", true)).isEmpty());
        assertEquals(0, receiver.expectedOffset(chunk(11, 2, 3, "", false)));

        Snapshot newer = receiver.accept(chunk(11, 2, 0, "new", true)).orElseThrow();
        assertEquals(11, newer.lastIncludedIndex());
        assertEquals("new", new String(newer.data()));
    }

    @Test
    void aRepeatedFirstChunkStartsAgain() {
        receiver.accept(chunk(10, 2, 0, "abc", false));
        receiver.accept(chunk(10, 2, 3, "de", false));
        receiver.accept(chunk(10, 2, 0, "abc", false));
        assertEquals(3, receiver.expectedOffset(chunk(10, 2, 0, "", false)));
    }

    @Test
    void clearDropsAPartialSnapshot() {
        receiver.accept(chunk(10, 2, 0, "abc", false));
        receiver.clear();
        assertTrue(receiver.accept(chunk(10, 2, 3, "d", true)).isEmpty());
    }

    private static InstallSnapshotRequest chunk(long index, long term, long offset, String data, boolean done) {
        return InstallSnapshotRequest.newBuilder()
                .setTerm(term).setLeaderId("leader")
                .setLastIncludedIndex(index).setLastIncludedTerm(term)
                .setOffset(offset).setData(ByteString.copyFromUtf8(data)).setDone(done)
                .build();
    }
}
