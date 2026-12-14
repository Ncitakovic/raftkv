package io.github.ncitakovic.raftkv.raft;

/**
 * A proposed command was written to the leader's log, but the leader stepped down (or stopped)
 * before it was committed. That does <b>not</b> mean the command failed: it may already be on a
 * majority, and the next leader will then commit and apply it. Or it may be lost. The client cannot
 * tell which (DESIGN §4.5).
 */
public final class OutcomeUnknownException extends Exception {

    public OutcomeUnknownException(String message) {
        super(message);
    }

    public OutcomeUnknownException(String message, Throwable cause) {
        super(message, cause);
    }
}
