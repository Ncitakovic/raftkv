package io.github.ncitakovic.raftkv.raft;

import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The follower's log rules for an {@code AppendEntries} (Raft paper §5.3, Figure 2).
 *
 * <p>The caller ({@link RaftNode}) has already checked the term: the request comes from the leader
 * of this node's current term. What is left is the log:
 *
 * <ol>
 *   <li><b>Consistency check.</b> Reject unless this log has an entry at {@code prev_log_index} with
 *       term {@code prev_log_term}. The reply's {@code conflict_index} tells the leader where to try
 *       next: just past the end of a log that is too short, or the first index of the conflicting
 *       term, so a whole term of wrong entries costs one round trip instead of one per entry.
 *   <li><b>Conflicts.</b> For each new entry: if this log already has an entry at that index with
 *       the same term, keep it (Log Matching: it is the same entry, and so is everything before it).
 *       If the term differs, delete that entry and everything after it, then append the rest. A
 *       delayed or repeated request therefore never deletes anything: its entries all match.
 *   <li><b>Durability.</b> New entries are fsync'd by {@link RaftLog} before this method returns,
 *       so the caller may reply {@code success} at once.
 *   <li><b>Commit.</b> {@code commitIndex = max(commitIndex, min(leader_commit, matchIndex))}, where
 *       {@code matchIndex = prev_log_index + entries}: the last entry known to match the leader. An
 *       entry after it may still be a stale leftover, so it is never marked committed here.
 * </ol>
 *
 * <p><b>Snapshots.</b> Entries up to this log's base are deleted because a snapshot covers them.
 * They were committed, so they match every leader's log: a request that starts below the base is
 * checked from the base on, and the entries it carries up to the base are skipped. A leader whose
 * entry at the base has a different term contradicts a committed entry, which is a bug
 * ({@link IllegalStateException}, as below).
 *
 * <p>A malformed request (an entry without a valid type or term, terms going down, or a
 * {@code prev_log_term} for index 0) is rejected without touching the log.
 *
 * <p>Committed entries are never deleted: Leader Completeness guarantees that they match every later
 * leader's log. If a request would delete one anyway, that is a bug elsewhere, and this class throws
 * {@link IllegalStateException} instead of losing an acknowledged write.
 *
 * <p>Not thread-safe: called only on the Raft thread.
 */
final class AppendEntriesHandler {

    /**
     * @param success the log passed the consistency check and now holds the leader's entries
     * @param matchIndex on success, the last index known to match the leader's log; otherwise 0
     * @param conflictIndex on a failed check, where the leader should try next; otherwise 0
     * @param commitIndex this node's commit index after the request (never lower than before)
     */
    record Result(boolean success, long matchIndex, long conflictIndex, long commitIndex) {}

    private final RaftLog log;

    AppendEntriesHandler(RaftLog log) {
        this.log = Objects.requireNonNull(log, "log");
    }

    /**
     * Applies the log part of a request from the current leader.
     *
     * @param commitIndex this node's commit index before the request
     * @throws IOException if the log could not be written; the caller must stop and not reply
     */
    Result handle(AppendEntriesRequest request, long commitIndex) throws IOException {
        long prevIndex = request.getPrevLogIndex();
        long prevTerm = request.getPrevLogTerm();
        List<LogEntry> entries = decode(request);
        if (entries == null) {
            return rejected(0, commitIndex);
        }

        long originalPrevIndex = prevIndex;
        int originalCount = entries.size();
        long base = log.baseIndex();
        if (prevIndex < base) {
            // 0) Everything up to the base is committed and matches the leader: start the check there.
            int covered = (int) Math.min(entries.size(), base - prevIndex);
            LogEntry last = covered > 0 ? entries.get(covered - 1) : null;
            if (last != null && last.index() == base && last.term() != log.baseTerm()) {
                throw new IllegalStateException("Leader " + request.getLeaderId() + " has term "
                        + last.term() + " at index " + base + ", but the snapshot there has term "
                        + log.baseTerm());
            }
            entries = entries.subList(covered, entries.size());
            prevIndex = base;
            prevTerm = log.baseTerm();
        }

        // 1) Consistency check.
        if (prevIndex > log.lastIndex()) {
            return rejected(log.lastIndex() + 1, commitIndex);
        }
        long myPrevTerm = log.termAt(prevIndex);
        if (myPrevTerm != prevTerm) {
            if (prevIndex == base && base > 0) {
                throw new IllegalStateException("Leader " + request.getLeaderId() + " has term " + prevTerm
                        + " at index " + base + ", but the snapshot there has term " + myPrevTerm);
            }
            return rejected(firstIndexOfTerm(prevIndex, myPrevTerm), commitIndex);
        }

        // 2) Skip entries we already have; at the first conflict, delete our suffix; append the rest.
        int firstNew = 0;
        while (firstNew < entries.size()) {
            LogEntry entry = entries.get(firstNew);
            if (entry.index() > log.lastIndex()) {
                break;
            }
            if (log.termAt(entry.index()) != entry.term()) {
                if (entry.index() <= commitIndex) {
                    throw new IllegalStateException("Leader " + request.getLeaderId() + " conflicts with committed entry "
                            + entry.index() + " (commit index " + commitIndex + ")");
                }
                log.truncateFrom(entry.index());
                break;
            }
            firstNew++;
        }
        // 3) One fsync for everything new.
        log.append(entries.subList(firstNew, entries.size()));

        // 4) Only entries verified against the leader may be marked committed.
        long matchIndex = originalPrevIndex + originalCount;
        long newCommit = Math.max(commitIndex, Math.min(request.getLeaderCommit(), matchIndex));
        return new Result(true, matchIndex, 0, newCommit);
    }

    /** The request's entries at their indexes, or null if the request is malformed. */
    private static List<LogEntry> decode(AppendEntriesRequest request) {
        long prevIndex = request.getPrevLogIndex();
        long prevTerm = request.getPrevLogTerm();
        if (prevIndex == 0 && prevTerm != 0) {
            return null; // the empty prefix has no term
        }
        List<LogEntry> entries = new ArrayList<>(request.getEntriesCount());
        long previousTerm = prevTerm;
        for (int i = 0; i < request.getEntriesCount(); i++) {
            LogEntry entry;
            try {
                entry = EntryCodec.fromProto(prevIndex + 1 + i, request.getEntries(i));
            } catch (IllegalArgumentException e) {
                return null;
            }
            // Terms never go down along a log, and no leader sends entries from a term after its own.
            if (entry.term() < previousTerm || entry.term() > request.getTerm()) {
                return null;
            }
            previousTerm = entry.term();
            entries.add(entry);
        }
        return entries;
    }

    /** The first index of the run of {@code term} entries that ends at {@code index}. */
    private long firstIndexOfTerm(long index, long term) {
        long first = index;
        while (first - 1 > log.baseIndex() && log.termAt(first - 1) == term) {
            first--;
        }
        return first;
    }

    private static Result rejected(long conflictIndex, long commitIndex) {
        return new Result(false, 0, conflictIndex, commitIndex);
    }
}
