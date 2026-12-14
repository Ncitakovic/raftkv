package io.github.ncitakovic.raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.CommandType;
import io.github.ncitakovic.raftkv.api.v1.Entry;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class EntryCodecTest {

    @Test
    void everyCommandTypeSurvivesARoundTripThroughTheWire() throws Exception {
        List<LogEntry> entries = List.of(
                new LogEntry(5, 2, Command.put("user:1", "Nikola".getBytes(StandardCharsets.UTF_8))),
                new LogEntry(6, 2, Command.delete("user:1")),
                new LogEntry(7, 3, Command.noop()),
                new LogEntry(8, 3, Command.put("empty", new byte[0])));
        AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                .setTerm(3).setLeaderId("a").setPrevLogIndex(4).setPrevLogTerm(2).setLeaderCommit(4)
                .addAllEntries(entries.stream().map(EntryCodec::toProto).toList())
                .build();

        AppendEntriesRequest received = AppendEntriesRequest.parseFrom(request.toByteArray());

        assertEquals(4, received.getPrevLogIndex());
        assertEquals(2, received.getPrevLogTerm());
        assertEquals(4, received.getLeaderCommit());
        for (int i = 0; i < entries.size(); i++) {
            long index = received.getPrevLogIndex() + 1 + i;
            assertEquals(entries.get(i), EntryCodec.fromProto(index, received.getEntries(i)));
        }
    }

    @Test
    void responseFieldsSurviveARoundTrip() throws Exception {
        AppendEntriesResponse response = AppendEntriesResponse.newBuilder()
                .setTerm(4).setSuccess(false).setConflictIndex(3).build();
        assertEquals(response, AppendEntriesResponse.parseFrom(response.toByteArray()));
        AppendEntriesResponse ok = AppendEntriesResponse.newBuilder().setTerm(4).setSuccess(true).setMatchIndex(9).build();
        assertEquals(9, AppendEntriesResponse.parseFrom(ok.toByteArray()).getMatchIndex());
    }

    @Test
    void entryWithoutACommandTypeIsRejected() {
        Entry unset = Entry.newBuilder().setTerm(1).setKey("k").build();
        assertThrows(IllegalArgumentException.class, () -> EntryCodec.fromProto(1, unset));
        Entry unknown = Entry.newBuilder().setTerm(1).setTypeValue(42).build();
        assertThrows(IllegalArgumentException.class, () -> EntryCodec.fromProto(1, unknown));
    }

    @Test
    void entryWithoutATermIsRejected() {
        Entry noTerm = Entry.newBuilder().setType(CommandType.COMMAND_TYPE_PUT).setKey("k")
                .setValue(ByteString.copyFromUtf8("v")).build();
        assertThrows(IllegalArgumentException.class, () -> EntryCodec.fromProto(1, noTerm));
    }
}
