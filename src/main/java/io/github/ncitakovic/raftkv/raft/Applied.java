package io.github.ncitakovic.raftkv.raft;

/**
 * The outcome of a command proposed with {@link RaftNode#propose}: it was committed and applied.
 *
 * @param index the log index of the command
 * @param existed what {@link StateMachine#apply} returned for it
 */
public record Applied(long index, boolean existed) {}
