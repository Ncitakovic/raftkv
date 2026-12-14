package io.github.ncitakovic.raftkv.raft;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.CommandType;
import io.github.ncitakovic.raftkv.api.v1.Entry;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;

/**
 * Converts log entries to and from their wire form ({@link Entry} in raft.proto).
 *
 * <p>The wire form has no index: in an AppendEntries request the entries sit at
 * {@code prev_log_index + 1, + 2, ...}, so the receiver supplies the index when decoding.
 */
final class EntryCodec {

    private EntryCodec() {
    }

    static Entry toProto(LogEntry entry) {
        Command c = entry.command();
        return Entry.newBuilder()
                .setTerm(entry.term())
                .setType(switch (c.type()) {
                    case PUT -> CommandType.COMMAND_TYPE_PUT;
                    case DELETE -> CommandType.COMMAND_TYPE_DELETE;
                    case NOOP -> CommandType.COMMAND_TYPE_NOOP;
                })
                .setKey(c.key())
                .setValue(ByteString.copyFrom(c.value()))
                .build();
    }

    /**
     * Decodes the entry that sits at {@code index}.
     *
     * @throws IllegalArgumentException if the entry has no valid command type or a term below 1
     *     (every entry is created by a leader, and leaders exist only from term 1 on)
     */
    static LogEntry fromProto(long index, Entry entry) {
        if (entry.getTerm() < 1) {
            throw new IllegalArgumentException("Entry at index " + index + " has no term");
        }
        Command.Type type = switch (entry.getType()) {
            case COMMAND_TYPE_PUT -> Command.Type.PUT;
            case COMMAND_TYPE_DELETE -> Command.Type.DELETE;
            case COMMAND_TYPE_NOOP -> Command.Type.NOOP;
            case COMMAND_TYPE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("Entry at index " + index + " has no valid command type");
        };
        return new LogEntry(index, entry.getTerm(), new Command(type, entry.getKey(), entry.getValue().toByteArray()));
    }
}
