package io.github.ncitakovic.raftkv.raft;

import com.google.protobuf.ByteString;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.Entry;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotResponse;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteRequest;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.log.Snapshot;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Raft node: leader election (Raft paper §5.2, with PreVote) and log replication (§5.3, §5.4).
 *
 * <p><b>Election.</b>
 *
 * <ul>
 *   <li><b>Follower.</b> Waits a random election timeout (150–300 ms by default). The timer is
 *       reset only when a valid {@code AppendEntries} arrives from the current leader, or when this
 *       node grants its (real) vote. If it expires, the node becomes a pre-candidate.
 *   <li><b>Pre-candidate</b> (PreVote, Ongaro thesis §9.6). Asks every peer "would you vote for me
 *       in term {@code currentTerm + 1}?" without changing its term or vote. Peers that still hear
 *       from a leader say no. With a majority of yeses (its own included) it becomes a candidate; if
 *       the timeout expires first, it tries another PreVote round in the same term. So a node that
 *       restarted or was cut off cannot raise its term and push a healthy leader out.
 *   <li><b>Candidate.</b> Increments its term and votes for itself in one durable write
 *       ({@link PersistentState#startElection}), asks every peer for a vote, and starts a new
 *       random timeout. With votes from a majority (its own included) it becomes leader; if the
 *       timeout expires first (a split vote), it goes back to a PreVote round.
 *   <li><b>Any role.</b> A real request or response carrying a higher term moves the node to that term
 *       and makes it a follower.
 * </ul>
 *
 * <p><b>Replication.</b>
 *
 * <ul>
 *   <li><b>Leader.</b> On election it appends a {@code NOOP} entry of its own term: entries of earlier
 *       terms can only be committed through an entry of the current term. It keeps {@code nextIndex}
 *       and {@code matchIndex} per follower and sends each one the entries from its
 *       {@code nextIndex} on, at once after every append and every 50 ms (an empty request is the
 *       heartbeat). A rejection moves {@code nextIndex} back to the follower's {@code conflict_index}.
 *   <li><b>Commit</b> (§5.4.2). An entry is committed once it is on a majority (the leader's own
 *       log included) <i>and</i> it is from the leader's current term. Older entries become committed
 *       with it, as its prefix. Counting replicas of an older-term entry is not safe (Figure 8).
 *   <li><b>Follower.</b> {@link AppendEntriesHandler} applies the log rules; the commit index follows
 *       the leader's up to the last entry it has verified.
 *   <li><b>Apply.</b> Committed entries go to the {@link StateMachine} in order, exactly once, on
 *       this node's Raft thread. {@link #propose} completes when its entry is applied.
 *   <li><b>Check-quorum.</b> A leader that has not heard an answer in its term from a majority
 *       (itself included) within {@code electionTimeoutMax} steps down on its next heartbeat. A leader
 *       cut off in a minority would otherwise stay leader until it heard a newer term, and its
 *       clients would wait on it instead of being sent elsewhere. Stepping down is always safe.
 *   <li><b>Group commit.</b> A proposal is not written at once: it joins a batch, and a flush task
 *       queued behind the proposals already waiting on the Raft thread appends the whole batch with
 *       one fsync. Under load, the proposals that arrive while one fsync runs share the next one.
 *       {@link RaftConfig#groupCommit} off writes each proposal on its own.
 *   <li><b>Step-down.</b> Proposals still waiting fail with {@link OutcomeUnknownException}: their
 *       entries may still be committed by the next leader. Proposals still in a batch were never
 *       written and fail with {@link NotLeaderException}.
 * </ul>
 *
 * <p><b>Snapshots</b> (§7). Once {@link RaftConfig#snapshotThreshold} entries have been applied
 * since the last snapshot, this thread captures the state machine at {@code lastApplied} (only
 * committed entries, never more) and hands it to the snapshot writer, which encodes and saves it on
 * its own thread. When it is durable, this thread deletes the log entries it covers. On start the
 * latest snapshot is loaded first: the state machine is restored from it and the commit index starts
 * at its index, since it holds only committed entries.
 *
 * <p><b>InstallSnapshot</b> (§7). A follower whose {@code nextIndex} is at or below the leader's log
 * base needs entries the leader no longer has: the leader sends its latest snapshot instead, in
 * chunks, one at a time (the next goes when the previous is answered; an unanswered one is sent again
 * after {@code electionTimeoutMax}). The follower checks the term and resets its election timer as for
 * an {@code AppendEntries}, saves the snapshot, keeps its log after the snapshot only if its own entry
 * at the snapshot's index has the snapshot's term (Log Matching: then everything before is the same
 * too) and otherwise deletes the whole log, and restores its state machine from it.
 *
 * <p><b>One thread.</b> All state is read and changed only by tasks on the {@link Scheduler}, which
 * runs them one at a time. Incoming RPCs, proposals and transport responses are handed to that
 * thread; nothing here needs a lock. {@link #status()} is a snapshot published for other threads.
 *
 * <p><b>Durability.</b> A term or vote is fsync'd by {@link PersistentState} before any reply or
 * RequestVote is sent, and log entries are fsync'd by {@link RaftLog} before a follower replies or
 * a leader counts itself. If a write fails, the node stops (fail-stop): carrying on without durable
 * state could let it vote twice in one term or count an entry it does not have.
 */
public final class RaftNode {

    private static final Logger log = LoggerFactory.getLogger(RaftNode.class);

    /** Most entries sent in one AppendEntries; the rest follow as soon as the reply arrives. */
    static final int MAX_ENTRIES_PER_REQUEST = 64;

    /**
     * Most bytes of entries in one AppendEntries, unless its first entry alone is larger (a value may
     * be 1 MiB). gRPC refuses messages above 4 MiB, and a follower that refuses every request would
     * neither catch up nor count as answering the leader.
     */
    static final int MAX_ENTRY_BYTES_PER_REQUEST = 1024 * 1024;

    /** An AppendEntries above this size is large: it may take longer than a heartbeat to arrive. */
    static final int LARGE_REQUEST_BYTES = 64 * 1024;

    /** How long a large AppendEntries may take before it counts as lost. */
    public static final Duration LARGE_REQUEST_TIMEOUT = Duration.ofSeconds(2);

    /** Whether {@code request} is large, so that its transport must give it {@link #LARGE_REQUEST_TIMEOUT}. */
    public static boolean isLarge(AppendEntriesRequest request) {
        return request.getSerializedSize() > LARGE_REQUEST_BYTES;
    }

    private final String selfId;
    private final List<String> peerIds;
    private final PersistentState state;
    private final RaftLog raftLog;
    private final StateMachine stateMachine;
    private final VoteHandler voteHandler;
    private final AppendEntriesHandler appendHandler;
    private final RaftTransport transport;
    private final Scheduler scheduler;
    private final RandomGenerator random;
    private final RaftConfig config;
    private final SnapshotStore snapshots;
    private final Executor snapshotWriter;
    private final int majority;

    // ---- Raft-thread state: read and written only by tasks on the scheduler ----
    private boolean started;
    private boolean stopped;
    private Role role = Role.FOLLOWER;
    private String leaderId; // null = unknown in the current term
    // Pre-candidate: PreVote yeses of the current round. Candidate: votes of the current term.
    private final Set<String> votesReceived = new HashSet<>();
    // PreVote rounds keep the term, so a reply is matched to its round by this counter instead.
    private long preVoteRound;
    private boolean heardFromLeader; // a valid AppendEntries has arrived at least once
    private long lastLeaderContactMs; // scheduler time of the latest one
    private Cancellable electionTimer; // null = not running (a leader has none)
    private Cancellable heartbeatTimer; // leader only
    // Volatile state (Figure 2): rebuilt after a restart, as the leader's commit index becomes known.
    private long commitIndex;
    private long lastApplied;
    // Snapshots: index of the latest durable one, and whether the writer is busy with the next.
    private long snapshotIndex;
    private boolean snapshotInProgress;
    // Leader only: reset on every election.
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final NavigableMap<Long, CompletableFuture<Applied>> pending = new TreeMap<>();
    // ReadIndex: every AppendEntries this node sends gets a number; per peer, the highest number it
    // answered in this term. A read is confirmed by answers to requests sent after it arrived.
    private long requestSeq;
    private final Map<String, Long> answeredSeq = new HashMap<>();
    // Check-quorum: when each peer last answered this leadership, and when it began.
    private final Map<String, Long> lastAnswerMs = new HashMap<>();
    private long leaderSinceMs;
    private final List<PendingRead> pendingReads = new ArrayList<>();

    private record PendingRead(long readIndex, long afterSeq, CompletableFuture<Long> result) {}

    // Group commit: proposals accepted in this term but not yet written, and whether a flush is queued.
    private record Proposal(Command command, CompletableFuture<Applied> result) {}
    private final List<Proposal> batch = new ArrayList<>();
    private boolean flushQueued;

    // Snapshots: the latest one, kept in memory for InstallSnapshot (null = none yet); per follower,
    // the transfer in progress (leader only); and the chunks of one being received (follower).
    private Snapshot latestSnapshot;
    private final Map<String, SnapshotTransfer> transfers = new HashMap<>();
    // Per peer, the large AppendEntries on its way to it, if any: its entries are not sent again meanwhile.
    private final Map<String, LargeRequest> largeInFlight = new HashMap<>();

    /** A large AppendEntries by its number ({@link #requestSeq}), and when it was sent. */
    private record LargeRequest(long seq, long sentAtMs) {}
    private final SnapshotReceiver snapshotReceiver = new SnapshotReceiver();

    /** A snapshot being sent to one follower: the next offset to send, and the last chunk in flight. */
    private static final class SnapshotTransfer {
        final Snapshot snapshot;
        int offset;
        boolean inFlight;
        long sentAtMs;

        SnapshotTransfer(Snapshot snapshot) {
            this.snapshot = snapshot;
        }
    }

    private volatile RaftStatus status;
    private volatile StatusListener statusListener = StatusListener.NONE;
    private volatile long publishedCommitIndex;
    private volatile long publishedLastApplied;
    private volatile long publishedSnapshotIndex;

    /**
     * @param selfId this node's ID, as stored in {@code votedFor} and sent as {@code candidate_id}
     * @param peerIds the other members of the cluster (not including this node)
     * @param raftLog this node's log; used only on the Raft thread from now on
     * @param stateMachine receives committed entries from index 1 on; must start empty
     * @param random source of election timeouts; used only on the Raft thread
     */
    public RaftNode(String selfId, Collection<String> peerIds, PersistentState state, RaftLog raftLog,
            StateMachine stateMachine, RaftTransport transport, Scheduler scheduler, RandomGenerator random,
            RaftConfig config) {
        this(selfId, peerIds, state, raftLog, stateMachine, transport, scheduler, random, config, SnapshotStore.NONE,
                Runnable::run);
        if (config.snapshotThreshold() > 0) {
            throw new IllegalArgumentException("Snapshots need a SnapshotStore and a snapshot writer");
        }
    }

    /**
     * @param snapshots where snapshots are loaded from on start and saved to
     * @param snapshotWriter runs the encoding and saving of a snapshot off the Raft thread
     */
    public RaftNode(String selfId, Collection<String> peerIds, PersistentState state, RaftLog raftLog,
            StateMachine stateMachine, RaftTransport transport, Scheduler scheduler, RandomGenerator random,
            RaftConfig config, SnapshotStore snapshots, Executor snapshotWriter) {
        this.selfId = Objects.requireNonNull(selfId, "selfId");
        if (selfId.isBlank()) {
            throw new IllegalArgumentException("selfId must not be blank");
        }
        Set<String> peers = new LinkedHashSet<>(Objects.requireNonNull(peerIds, "peerIds"));
        if (peers.size() != peerIds.size()) {
            throw new IllegalArgumentException("Duplicate peer IDs: " + peerIds);
        }
        if (peers.contains(selfId)) {
            throw new IllegalArgumentException("peerIds must not contain this node's own ID " + selfId);
        }
        this.peerIds = List.copyOf(peers);
        this.state = Objects.requireNonNull(state, "state");
        this.raftLog = Objects.requireNonNull(raftLog, "raftLog");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.voteHandler = new VoteHandler(state, raftLog::lastIndex, raftLog::lastTerm);
        this.appendHandler = new AppendEntriesHandler(raftLog);
        this.transport = Objects.requireNonNull(transport, "transport");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.random = Objects.requireNonNull(random, "random");
        this.config = Objects.requireNonNull(config, "config");
        this.snapshots = Objects.requireNonNull(snapshots, "snapshots");
        this.snapshotWriter = Objects.requireNonNull(snapshotWriter, "snapshotWriter");
        this.majority = (this.peerIds.size() + 1) / 2 + 1;
        this.status = new RaftStatus(Role.FOLLOWER, state.currentTerm(), Optional.empty());
    }

    /**
     * Sets who is told about status changes and about the node stopping (e.g. the readiness health
     * check). Set it before {@link #start()}; it is called on the Raft thread.
     */
    public void setStatusListener(StatusListener listener) {
        this.statusListener = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Loads the latest snapshot, then starts as a follower in the persisted term, with a fresh
     * election timeout. A single-node cluster does not wait for it: nobody else could lead, so it
     * becomes leader at once. If the snapshot cannot be loaded or does not fit the log, the node
     * stops.
     */
    public void start() {
        scheduler.execute(() -> {
            if (started || stopped) {
                return;
            }
            started = true;
            try {
                recoverFromSnapshot();
            } catch (IOException | RuntimeException e) {
                failStop(e);
                return;
            }
            role = Role.FOLLOWER;
            publishStatus();
            logRoleChange();
            if (peerIds.isEmpty()) {
                onElectionTimeout();
            } else {
                resetElectionTimer();
            }
        });
    }

    /**
     * Cancels all timers and fails proposals still waiting (outcome unknown). Afterwards responses
     * are ignored, and incoming RPCs and new proposals fail.
     */
    public void stop() {
        scheduler.execute(() -> stopNow("node " + selfId + " stopped"));
    }

    public RaftStatus status() {
        return status;
    }

    /** Highest log index known to be committed; may lag the Raft thread slightly. */
    public long commitIndex() {
        return publishedCommitIndex;
    }

    /** Highest log index applied to the state machine; may lag the Raft thread slightly. */
    public long lastApplied() {
        return publishedLastApplied;
    }

    // ---- snapshots ----

    /**
     * Restores the state machine from the latest snapshot and makes the log fit it. The snapshot is
     * always written before the log is compacted, so the log's base is never past it. If the log
     * still holds the snapshot's last entry (a crash before compaction), the covered entries are
     * deleted now; if it does not, the log is from before the snapshot and is started again after it.
     */
    private void recoverFromSnapshot() throws IOException {
        Optional<Snapshot> loaded = snapshots.load();
        if (loaded.isEmpty()) {
            if (raftLog.baseIndex() > 0) {
                throw new IOException("The Raft log starts after index " + raftLog.baseIndex()
                        + " but there is no snapshot: the entries before it are lost");
            }
            return;
        }
        Snapshot snapshot = loaded.get();
        long index = snapshot.lastIncludedIndex();
        long term = snapshot.lastIncludedTerm();
        if (raftLog.baseIndex() > index) {
            throw new IOException("The Raft log starts after index " + raftLog.baseIndex()
                    + ", past the snapshot at " + index + ": the entries between them are lost");
        }
        if (raftLog.lastIndex() >= index && raftLog.termAt(index) == term) {
            raftLog.compactUpTo(index, term);
        } else {
            log.warn("node {}: the Raft log does not hold the snapshot's last entry {} (term {}); starting the log after it",
                    selfId, index, term);
            raftLog.resetTo(index, term);
        }
        stateMachine.restore(index, snapshot.data());
        commitIndex = index;
        lastApplied = index;
        snapshotIndex = index;
        latestSnapshot = snapshot;
        publishedSnapshotIndex = index;
        publishedCommitIndex = index;
        publishedLastApplied = index;
        log.info("node {} restored {}", selfId, snapshot);
    }

    /**
     * Starts a snapshot at {@code lastApplied} if the threshold is reached and none is in progress.
     * Only the capture runs here; encoding and saving run on the snapshot writer.
     */
    private void maybeTakeSnapshot() {
        long threshold = config.snapshotThreshold();
        if (threshold <= 0 || snapshotInProgress || stopped || lastApplied - snapshotIndex < threshold) {
            return;
        }
        long index = lastApplied;
        long term = raftLog.termAt(index);
        StateMachine.SnapshotEncoder encoder = stateMachine.snapshot();
        snapshotInProgress = true;
        try {
            snapshotWriter.execute(() -> {
                Runnable then;
                try {
                    Snapshot snapshot = new Snapshot(index, term, encoder.encode());
                    snapshots.save(snapshot);
                    then = () -> onSnapshotSaved(snapshot);
                } catch (Exception | Error e) {
                    // An Error too (e.g. OutOfMemoryError): unhandled, it would leave snapshotInProgress
                    // set for good, so no later snapshot could be taken or installed.
                    then = () -> onSnapshotFailed(e);
                }
                try {
                    scheduler.execute(then);
                } catch (RejectedExecutionException e) {
                    // The node stopped meanwhile; the next start compacts up to a saved snapshot.
                    log.debug("node {}: stopped before the snapshot at {} was handled", selfId, index);
                }
            });
        } catch (RejectedExecutionException e) {
            snapshotInProgress = false; // the writer is shutting down with the node
            log.debug("node {}: snapshot writer refused the task: {}", selfId, e.toString());
        }
    }

    /** {@code snapshot} is durable: the log entries it covers can go. */
    private void onSnapshotSaved(Snapshot snapshot) {
        snapshotInProgress = false;
        if (stopped) {
            return;
        }
        if (snapshot.lastIncludedIndex() <= snapshotIndex) {
            return; // a newer snapshot was installed from the leader meanwhile
        }
        snapshotIndex = snapshot.lastIncludedIndex();
        latestSnapshot = snapshot;
        publishedSnapshotIndex = snapshotIndex;
        try {
            raftLog.compactUpTo(snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm());
        } catch (IOException | RuntimeException e) {
            failStop(e);
            return;
        }
        maybeTakeSnapshot(); // entries applied meanwhile may already reach the threshold again
    }

    private void onSnapshotFailed(Throwable e) {
        snapshotInProgress = false;
        if (!stopped) {
            failStop(e instanceof Exception ex ? ex : new IOException("could not save a snapshot", e));
        }
    }

    /** Index of the latest durable snapshot (0 if none); for tests. May lag the Raft thread. */
    long snapshotIndex() {
        return publishedSnapshotIndex;
    }

    // ---- linearizable reads (ReadIndex) ----

    /**
     * ReadIndex (Ongaro thesis §6.4): completes with an index such that reading the state machine
     * now returns every write acknowledged before this call, never older data. Steps:
     *
     * <ol>
     *   <li>Only a leader that has committed an entry of its own term (its NOOP) knows the latest commit
     *       index (Raft paper §8); before that the future fails with {@link LeaderNotReadyException}.
     *   <li>The read index is the current commit index.
     *   <li>The leader confirms it is still leader: a majority (itself included) answers an
     *       AppendEntries sent after this call, in its term. A deposed leader that has not noticed
     *       yet cannot get that, so it never answers from stale data.
     *   <li>The future completes once the state machine has applied the read index.
     * </ol>
     *
     * Fails with {@link NotLeaderException} on a follower or if the leader steps down first, and with
     * {@link IllegalStateException} if the node is not running. A read has no side effects, so the
     * client may always retry it.
     */
    public CompletableFuture<Long> readIndex() {
        CompletableFuture<Long> result = new CompletableFuture<>();
        scheduler.execute(() -> {
            if (!running(result)) {
                return;
            }
            if (role != Role.LEADER) {
                result.completeExceptionally(new NotLeaderException(selfId, Optional.ofNullable(leaderId)));
                return;
            }
            if (raftLog.termAt(commitIndex) != state.currentTerm()) {
                result.completeExceptionally(new LeaderNotReadyException(
                        "leader " + selfId + " has not committed an entry of term " + state.currentTerm() + " yet"));
                return;
            }
            pendingReads.add(new PendingRead(commitIndex, requestSeq, result));
            if (peerIds.isEmpty()) {
                confirmReads(); // a majority of one: itself
            } else {
                sendAppendEntriesToAll();
            }
        });
        return result;
    }

    /** Completes the reads that a majority has confirmed and the state machine has caught up with. */
    private void confirmReads() {
        var it = pendingReads.iterator();
        while (it.hasNext()) {
            PendingRead read = it.next();
            int confirmed = 1; // this leader
            for (String peer : peerIds) {
                if (answeredSeq.getOrDefault(peer, 0L) > read.afterSeq()) {
                    confirmed++;
                }
            }
            if (confirmed >= majority && lastApplied >= read.readIndex()) {
                it.remove();
                read.result().complete(read.readIndex());
            }
        }
    }

    private void failReads(Exception reason) {
        List<PendingRead> waiting = new ArrayList<>(pendingReads);
        pendingReads.clear();
        answeredSeq.clear();
        for (PendingRead read : waiting) {
            read.result().completeExceptionally(reason);
        }
    }

    // ---- client proposals ----

    /**
     * Appends {@code command} to the log if this node is the leader, and completes when the command
     * is committed and applied. The future fails with:
     *
     * <ul>
     *   <li>{@link NotLeaderException} if this node is not the leader: nothing was written;
     *   <li>{@link OutcomeUnknownException} if the node stepped down or stopped before the entry was
     *       committed: it may still be committed later;
     *   <li>{@link IllegalStateException} if the node is not running: nothing was written.
     * </ul>
     */
    public CompletableFuture<Applied> propose(Command command) {
        Objects.requireNonNull(command, "command");
        CompletableFuture<Applied> result = new CompletableFuture<>();
        scheduler.execute(() -> {
            if (!running(result)) {
                return;
            }
            if (role != Role.LEADER) {
                result.completeExceptionally(new NotLeaderException(selfId, Optional.ofNullable(leaderId)));
                return;
            }
            batch.add(new Proposal(command, result));
            if (!config.groupCommit()) {
                flushBatch();
            } else if (!flushQueued) {
                flushQueued = true;
                scheduler.execute(this::flushBatch); // runs after the proposals already queued
            }
        });
        return result;
    }

    /**
     * Appends every proposal in the batch with one fsync, then replicates them. The batch only holds
     * proposals of the current leadership: stepping down or stopping empties it.
     */
    private void flushBatch() {
        flushQueued = false;
        if (batch.isEmpty() || stopped || role != Role.LEADER) {
            return;
        }
        List<Proposal> proposals = List.copyOf(batch);
        batch.clear();
        long term = state.currentTerm();
        List<LogEntry> entries = new ArrayList<>(proposals.size());
        for (Proposal proposal : proposals) {
            entries.add(new LogEntry(raftLog.lastIndex() + 1 + entries.size(), term, proposal.command()));
        }
        try {
            raftLog.append(entries);
        } catch (IOException e) {
            // The records may or may not have reached the disk before the failure.
            for (Proposal proposal : proposals) {
                proposal.result().completeExceptionally(
                        new OutcomeUnknownException("node " + selfId + " could not write its log", e));
            }
            failStop(e);
            return;
        }
        for (int i = 0; i < proposals.size(); i++) {
            pending.put(entries.get(i).index(), proposals.get(i).result());
        }
        advanceCommitIndex(); // a single-node cluster commits at once
        sendAppendEntriesToAll();
    }

    /** Fails the proposals that were never written. */
    private void failBatch(Exception reason) {
        List<Proposal> waiting = List.copyOf(batch);
        batch.clear();
        for (Proposal proposal : waiting) {
            proposal.result().completeExceptionally(reason);
        }
    }

    // ---- incoming RPCs ----

    /**
     * Handles a RequestVote from a candidate on the Raft thread. The future fails, and no reply
     * should be sent, if the node is not running or could not persist its new term or vote.
     */
    public CompletableFuture<RequestVoteResponse> onRequestVote(RequestVoteRequest request) {
        Objects.requireNonNull(request, "request");
        CompletableFuture<RequestVoteResponse> reply = new CompletableFuture<>();
        scheduler.execute(() -> {
            if (!running(reply)) {
                return;
            }
            try {
                reply.complete(handleRequestVote(request));
            } catch (IOException e) {
                failStop(e);
                reply.completeExceptionally(e);
            }
        });
        return reply;
    }

    /** Handles an AppendEntries from a leader on the Raft thread; fails like {@link #onRequestVote}. */
    public CompletableFuture<AppendEntriesResponse> onAppendEntries(AppendEntriesRequest request) {
        Objects.requireNonNull(request, "request");
        CompletableFuture<AppendEntriesResponse> reply = new CompletableFuture<>();
        scheduler.execute(() -> {
            if (!running(reply)) {
                return;
            }
            try {
                reply.complete(handleAppendEntries(request));
            } catch (IOException | IllegalStateException e) {
                // IllegalStateException: a request that would delete a committed entry. That is a bug
                // somewhere, and stopping is better than losing an acknowledged write.
                failStop(e);
                reply.completeExceptionally(e);
            }
        });
        return reply;
    }

    /** Handles an InstallSnapshot chunk from a leader on the Raft thread; fails like {@link #onRequestVote}. */
    public CompletableFuture<InstallSnapshotResponse> onInstallSnapshot(InstallSnapshotRequest request) {
        Objects.requireNonNull(request, "request");
        CompletableFuture<InstallSnapshotResponse> reply = new CompletableFuture<>();
        scheduler.execute(() -> {
            if (!running(reply)) {
                return;
            }
            try {
                reply.complete(handleInstallSnapshot(request));
            } catch (IOException | RuntimeException e) {
                failStop(e);
                reply.completeExceptionally(e);
            }
        });
        return reply;
    }

    private InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) throws IOException {
        // Malformed or from a deposed leader: refuse with our term, change nothing (as for AppendEntries).
        if (request.getTerm() < 1 || request.getLeaderId().isBlank() || request.getTerm() < state.currentTerm()
                || request.getLastIncludedIndex() < 1 || request.getLastIncludedTerm() < 1
                || request.getLastIncludedTerm() > request.getTerm()) {
            return installSnapshotReply(false, 0);
        }
        if (request.getTerm() > state.currentTerm()) {
            state.advanceTerm(request.getTerm());
        }
        heardFromLeader = true;
        lastLeaderContactMs = scheduler.nowMillis();
        resetElectionTimer();
        becomeFollower(request.getLeaderId());

        if (request.getLastIncludedIndex() <= commitIndex) {
            // Our state already holds everything it covers (committed entries match every leader).
            snapshotReceiver.clear();
            return installSnapshotReply(true, 0);
        }
        if (snapshotInProgress) {
            // Our own snapshot is being written to the same file; take this chunk again later.
            return installSnapshotReply(false, snapshotReceiver.expectedOffset(request));
        }
        Optional<Snapshot> complete = snapshotReceiver.accept(request);
        if (complete.isEmpty()) {
            return installSnapshotReply(false, snapshotReceiver.expectedOffset(request));
        }
        installSnapshot(complete.get());
        return installSnapshotReply(true, 0);
    }

    /**
     * Replaces this follower's state with {@code snapshot}, which is past its commit index. The
     * snapshot is saved before the log changes, as when taking one, so a crash leaves a state that
     * {@link #recoverFromSnapshot} can use.
     */
    private void installSnapshot(Snapshot snapshot) throws IOException {
        long index = snapshot.lastIncludedIndex();
        long term = snapshot.lastIncludedTerm();
        snapshots.save(snapshot);
        if (raftLog.lastIndex() >= index && raftLog.termAt(index) == term) {
            raftLog.compactUpTo(index, term); // the entries after it may be the leader's too: keep them
        } else {
            raftLog.resetTo(index, term);
        }
        stateMachine.restore(index, snapshot.data());
        commitIndex = index;
        lastApplied = index;
        snapshotIndex = index;
        latestSnapshot = snapshot;
        publishedCommitIndex = index;
        publishedLastApplied = index;
        publishedSnapshotIndex = index;
        log.info("node {} installed {} from leader {}", selfId, snapshot, leaderId);
    }

    private InstallSnapshotResponse installSnapshotReply(boolean installed, long nextOffset) {
        return InstallSnapshotResponse.newBuilder()
                .setTerm(state.currentTerm())
                .setInstalled(installed)
                .setNextOffset(nextOffset)
                .build();
    }

    private RequestVoteResponse handleRequestVote(RequestVoteRequest request) throws IOException {
        if (request.getPreVote()) {
            // A PreVote changes nothing here: no term, no vote, no role, and the timer keeps running.
            return voteHandler.handlePreVote(request, hasActiveLeader());
        }
        // VoteHandler applies the vote rules and may move us to a newer term. It cannot change our
        // role, so compare the term before and after to know whether to step down.
        long termBefore = state.currentTerm();
        RequestVoteResponse response = voteHandler.handle(request);
        // Reset before stepping down: becomeFollower arms a timer only if none is running, so a
        // leader that steps down and grants its vote draws one timeout, not two.
        if (response.getVoteGranted()) {
            resetElectionTimer();
        }
        if (state.currentTerm() > termBefore) {
            becomeFollower(null);
        }
        return response;
    }

    private AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) throws IOException {
        // Malformed (proto3 defaults for missing fields) or from a deposed leader: refuse, and send our
        // term so a stale leader steps down. Nothing changes here, and the timer keeps running.
        if (request.getTerm() < 1 || request.getLeaderId().isBlank() || request.getTerm() < state.currentTerm()) {
            return appendEntriesReply(false, 0, 0);
        }
        if (request.getTerm() > state.currentTerm()) {
            state.advanceTerm(request.getTerm());
        }
        // A valid AppendEntries from the leader of our term: follow it. Reset first (see handleRequestVote).
        heardFromLeader = true;
        lastLeaderContactMs = scheduler.nowMillis();
        resetElectionTimer();
        becomeFollower(request.getLeaderId());

        AppendEntriesHandler.Result result = appendHandler.handle(request, commitIndex);
        if (result.commitIndex() > commitIndex) {
            commitIndex = result.commitIndex();
            applyCommitted();
        }
        return appendEntriesReply(result.success(), result.matchIndex(), result.conflictIndex());
    }

    private AppendEntriesResponse appendEntriesReply(boolean success, long matchIndex, long conflictIndex) {
        return AppendEntriesResponse.newBuilder()
                .setTerm(state.currentTerm())
                .setSuccess(success)
                .setMatchIndex(matchIndex)
                .setConflictIndex(conflictIndex)
                .build();
    }

    /**
     * True if the cluster has a working leader as far as this node knows: it is the leader, or it
     * heard a valid AppendEntries within the minimum election timeout. A follower's own timeout is
     * never shorter than that, so as long as this holds, no election is needed.
     */
    private boolean hasActiveLeader() {
        if (role == Role.LEADER) {
            return true;
        }
        return heardFromLeader
                && scheduler.nowMillis() - lastLeaderContactMs < config.electionTimeoutMin().toMillis();
    }

    // ---- role changes ----

    /**
     * Follows {@code newLeaderId} (null if not yet known). Stops sending heartbeats, and a former
     * leader fails its waiting proposals (outcome unknown). A running election timer keeps running,
     * because only a valid AppendEntries or a granted vote may reset it; a leader has none, so one
     * is started.
     */
    private void becomeFollower(String newLeaderId) {
        Role previous = role;
        role = Role.FOLLOWER;
        leaderId = newLeaderId;
        votesReceived.clear();
        cancelHeartbeatTimer();
        if (previous == Role.LEADER) {
            nextIndex.clear();
            matchIndex.clear();
            transfers.clear();
            largeInFlight.clear();
            lastAnswerMs.clear();
            failBatch(new NotLeaderException(selfId, Optional.ofNullable(newLeaderId)));
            failPending("node " + selfId + " stepped down before the entry was committed");
            failReads(new NotLeaderException(selfId, Optional.ofNullable(newLeaderId)));
        }
        if (electionTimer == null) {
            resetElectionTimer();
        }
        publishStatus();
        if (previous != Role.FOLLOWER) {
            logRoleChange();
        }
    }

    /**
     * The election timeout expired: first ask whether an election could be won (PreVote), without
     * touching the term or the vote. Nothing is written to disk, so this needs no fsync.
     */
    private void becomePreCandidate() throws IOException {
        Role previous = role;
        role = Role.PRE_CANDIDATE;
        leaderId = null;
        votesReceived.clear();
        votesReceived.add(selfId);
        long round = ++preVoteRound;
        publishStatus();
        if (previous != Role.PRE_CANDIDATE) {
            logRoleChange(); // not every round: an isolated node would log one line per timeout
        }
        // If this round gets no majority, the next timeout starts another one, in the same term.
        resetElectionTimer();

        if (votesReceived.size() >= majority) { // a single-node cluster
            becomeCandidate();
            return;
        }
        RequestVoteRequest request = RequestVoteRequest.newBuilder()
                .setPreVote(true)
                .setTerm(state.currentTerm() + 1) // the term it would campaign in; not adopted by anyone
                .setCandidateId(selfId)
                .setLastLogIndex(raftLog.lastIndex())
                .setLastLogTerm(raftLog.lastTerm())
                .build();
        for (String peer : peerIds) {
            send(() -> transport.requestVote(peer, request),
                    (response, error) -> onPreVoteResponse(peer, round, response, error));
        }
    }

    private void becomeCandidate() throws IOException {
        // Term + 1 and a vote for ourselves, in one fsync'd write, before any RequestVote goes out.
        long electionTerm = state.startElection(selfId);
        role = Role.CANDIDATE;
        leaderId = null;
        votesReceived.clear();
        votesReceived.add(selfId);
        publishStatus();
        logRoleChange();
        // "Election times out": if this round gets no majority, the timer starts a new PreVote round.
        resetElectionTimer();

        if (votesReceived.size() >= majority) { // a single-node cluster
            becomeLeader();
            return;
        }
        RequestVoteRequest request = RequestVoteRequest.newBuilder()
                .setTerm(electionTerm)
                .setCandidateId(selfId)
                .setLastLogIndex(raftLog.lastIndex())
                .setLastLogTerm(raftLog.lastTerm())
                .build();
        for (String peer : peerIds) {
            send(() -> transport.requestVote(peer, request),
                    (response, error) -> onVoteResponse(peer, electionTerm, response, error));
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = selfId;
        votesReceived.clear();
        transfers.clear();
        largeInFlight.clear();
        lastAnswerMs.clear();
        leaderSinceMs = scheduler.nowMillis();
        cancelElectionTimer();
        for (String peer : peerIds) {
            nextIndex.put(peer, raftLog.lastIndex() + 1);
            matchIndex.put(peer, 0L);
        }
        publishStatus();
        logRoleChange();
        // The NOOP lets this leader commit entries of earlier terms, and tells it the commit index.
        try {
            raftLog.append(state.currentTerm(), Command.noop());
        } catch (IOException e) {
            failStop(e);
            return;
        }
        advanceCommitIndex(); // a single-node cluster commits at once
        sendAppendEntriesToAll();
        heartbeatTimer = scheduler.schedule(config.heartbeatInterval(), this::onHeartbeatTimer);
    }

    // ---- timers ----

    private void resetElectionTimer() {
        cancelElectionTimer();
        long min = config.electionTimeoutMin().toMillis();
        long max = config.electionTimeoutMax().toMillis();
        Duration timeout = Duration.ofMillis(random.nextLong(min, max + 1));
        electionTimer = scheduler.schedule(timeout, this::onElectionTimeout);
    }

    private void onElectionTimeout() {
        electionTimer = null;
        if (stopped || role == Role.LEADER) {
            return;
        }
        try {
            becomePreCandidate();
        } catch (IOException e) {
            failStop(e);
        }
    }

    private void onHeartbeatTimer() {
        heartbeatTimer = null;
        if (stopped || role != Role.LEADER) {
            return;
        }
        if (!heardFromMajority()) {
            log.info("node {}: no answer from a majority within {} ms; stepping down as leader of term {}",
                    selfId, config.electionTimeoutMax().toMillis(), state.currentTerm());
            becomeFollower(null);
            return;
        }
        sendAppendEntriesToAll();
        heartbeatTimer = scheduler.schedule(config.heartbeatInterval(), this::onHeartbeatTimer);
    }

    /**
     * Check-quorum: true while this leader is younger than {@code electionTimeoutMax}, or a majority
     * (itself included) answered it within the last {@code electionTimeoutMax}.
     */
    private boolean heardFromMajority() {
        long now = scheduler.nowMillis();
        long window = config.electionTimeoutMax().toMillis();
        if (now - leaderSinceMs < window) {
            return true;
        }
        int heard = 1;
        for (String peer : peerIds) {
            Long at = lastAnswerMs.get(peer);
            if (at != null && now - at < window) {
                heard++;
            }
        }
        return heard >= majority;
    }

    private void cancelElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel();
            electionTimer = null;
        }
    }

    private void cancelHeartbeatTimer() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel();
            heartbeatTimer = null;
        }
    }

    // ---- replication (leader) ----

    private void sendAppendEntriesToAll() {
        for (String peer : peerIds) {
            sendAppendEntries(peer);
        }
    }

    /**
     * Sends {@code peer} the entries from its nextIndex on (none: a heartbeat), with the commit index.
     *
     * <p>Entries that are still on their way are sent again, which costs little while they are small.
     * Large ones are not: on a slow link every heartbeat would add a copy, and the copies would take
     * so much of the link that none arrives in time. Until a large request is answered or lost, the
     * peer gets heartbeats without entries, which also confirm reads and keep it from an election.
     */
    private void sendAppendEntries(String peer) {
        long term = state.currentTerm();
        long next = nextIndex.get(peer);
        if (next <= raftLog.baseIndex()) {
            sendSnapshotChunk(peer); // the entries it needs are only in the snapshot now
            return;
        }
        transfers.remove(peer);
        long prev = next - 1;
        AppendEntriesRequest.Builder request = AppendEntriesRequest.newBuilder()
                .setTerm(term)
                .setLeaderId(selfId)
                .setPrevLogIndex(prev)
                .setPrevLogTerm(raftLog.termAt(prev))
                .setLeaderCommit(commitIndex);
        long entryBytes = 0;
        List<LogEntry> entries = awaitsLargeAnswer(peer) ? List.of() : raftLog.entriesFrom(next, MAX_ENTRIES_PER_REQUEST);
        for (LogEntry entry : entries) {
            Entry encoded = EntryCodec.toProto(entry);
            entryBytes += encoded.getSerializedSize();
            if (request.getEntriesCount() > 0 && entryBytes > MAX_ENTRY_BYTES_PER_REQUEST) {
                break;
            }
            request.addEntries(encoded);
        }
        AppendEntriesRequest built = request.build();
        long seq = ++requestSeq;
        if (isLarge(built)) {
            largeInFlight.put(peer, new LargeRequest(seq, scheduler.nowMillis()));
        }
        send(() -> transport.appendEntries(peer, built),
                (response, error) -> onAppendEntriesResponse(peer, term, seq, response, error));
    }

    /** Whether a large AppendEntries to {@code peer} is unanswered and not old enough to count as lost. */
    private boolean awaitsLargeAnswer(String peer) {
        LargeRequest large = largeInFlight.get(peer);
        return large != null && scheduler.nowMillis() - large.sentAtMs() < LARGE_REQUEST_TIMEOUT.toMillis();
    }

    private void onAppendEntriesResponse(String peer, long requestTerm, long seq, AppendEntriesResponse response,
            Throwable error) {
        if (stopped) {
            return;
        }
        LargeRequest large = largeInFlight.get(peer);
        if (large != null && large.seq() == seq) {
            largeInFlight.remove(peer); // answered or failed: its entries may be sent again
        }
        if (error != null) {
            log.debug("node {}: AppendEntries to {} failed: {}", selfId, peer, error.toString());
            return; // the next heartbeat retries
        }
        try {
            if (stepDownIfNewerTerm(response.getTerm())) {
                return;
            }
        } catch (IOException e) {
            failStop(e);
            return;
        }
        // Only replies to this leadership count: not after stepping down, nor from an earlier term of ours.
        if (role != Role.LEADER || state.currentTerm() != requestTerm) {
            return;
        }
        // Any answer in our term, accepted or not, shows the peer still saw us as its leader.
        answeredSeq.merge(peer, seq, Math::max);
        lastAnswerMs.put(peer, scheduler.nowMillis());
        confirmReads();
        long next = nextIndex.get(peer);
        long match = matchIndex.get(peer);
        if (response.getSuccess()) {
            // Replies can arrive out of order: matchIndex only ever goes up.
            long reported = Math.min(response.getMatchIndex(), raftLog.lastIndex());
            if (reported > match) {
                matchIndex.put(peer, reported);
                advanceCommitIndex();
            }
            nextIndex.put(peer, Math.max(next, matchIndex.get(peer) + 1));
            if (nextIndex.get(peer) <= raftLog.lastIndex() && !awaitsLargeAnswer(peer)) {
                sendAppendEntries(peer); // more to send: do not wait for the heartbeat
            }
        } else if (response.getConflictIndex() > 0) {
            // Move back, but never below what the follower is known to hold, nor forward (a stale reply).
            long retry = Math.max(match + 1, Math.min(response.getConflictIndex(), raftLog.lastIndex() + 1));
            if (retry < next) {
                nextIndex.put(peer, retry);
                largeInFlight.remove(peer); // what is on its way does not fit the peer's log
                sendAppendEntries(peer);
            }
        } else {
            log.warn("node {}: {} rejected an AppendEntries of term {} as malformed", selfId, peer, requestTerm);
        }
    }

    /**
     * Sends {@code peer} the next chunk of the snapshot it needs. One chunk is in flight at a time;
     * heartbeats send it again only once it has gone unanswered for {@code electionTimeoutMax}.
     */
    private void sendSnapshotChunk(String peer) {
        if (latestSnapshot == null) {
            throw new IllegalStateException("Log compacted up to " + raftLog.baseIndex() + " without a snapshot");
        }
        SnapshotTransfer transfer = transfers.get(peer);
        if (transfer == null || (transfer.offset == 0 && !transfer.inFlight && transfer.snapshot != latestSnapshot)) {
            transfer = new SnapshotTransfer(latestSnapshot);
            transfers.put(peer, transfer);
        }
        long now = scheduler.nowMillis();
        if (transfer.inFlight && now - transfer.sentAtMs < config.electionTimeoutMax().toMillis()) {
            return;
        }
        Snapshot snapshot = transfer.snapshot;
        int offset = transfer.offset;
        int length = Math.min(config.snapshotChunkBytes(), snapshot.size() - offset);
        boolean done = offset + length == snapshot.size();
        long term = state.currentTerm();
        InstallSnapshotRequest request = InstallSnapshotRequest.newBuilder()
                .setTerm(term)
                .setLeaderId(selfId)
                .setLastIncludedIndex(snapshot.lastIncludedIndex())
                .setLastIncludedTerm(snapshot.lastIncludedTerm())
                .setOffset(offset)
                .setData(ByteString.copyFrom(snapshot.chunk(offset, length)))
                .setDone(done)
                .build();
        transfer.inFlight = true;
        transfer.sentAtMs = now;
        long seq = ++requestSeq;
        send(() -> transport.installSnapshot(peer, request),
                (response, error) -> onInstallSnapshotResponse(peer, term, seq, snapshot, offset + length, response, error));
    }

    private void onInstallSnapshotResponse(String peer, long requestTerm, long seq, Snapshot sent, int sentUpTo,
            InstallSnapshotResponse response, Throwable error) {
        if (stopped) {
            return;
        }
        SnapshotTransfer transfer = transfers.get(peer);
        boolean current = transfer != null && transfer.snapshot == sent;
        if (error != null) {
            if (current) {
                transfer.inFlight = false; // the next heartbeat sends it again
            }
            log.debug("node {}: InstallSnapshot to {} failed: {}", selfId, peer, error.toString());
            return;
        }
        try {
            if (stepDownIfNewerTerm(response.getTerm())) {
                return;
            }
        } catch (IOException e) {
            failStop(e);
            return;
        }
        if (role != Role.LEADER || state.currentTerm() != requestTerm) {
            return;
        }
        answeredSeq.merge(peer, seq, Math::max);
        lastAnswerMs.put(peer, scheduler.nowMillis());
        confirmReads();
        if (response.getInstalled()) {
            if (current) {
                transfers.remove(peer);
            }
            long index = sent.lastIncludedIndex();
            if (index > matchIndex.get(peer)) {
                matchIndex.put(peer, index);
                advanceCommitIndex();
            }
            nextIndex.put(peer, Math.max(nextIndex.get(peer), index + 1));
            if (role == Role.LEADER && nextIndex.get(peer) <= raftLog.lastIndex()) {
                sendAppendEntries(peer);
            }
            return;
        }
        if (!current) {
            return; // an answer about a snapshot this leader no longer sends
        }
        transfer.inFlight = false;
        long wanted = response.getNextOffset();
        transfer.offset = wanted >= 0 && wanted <= sent.size() ? (int) wanted : 0;
        if (wanted == sentUpTo && wanted < sent.size()) {
            sendSnapshotChunk(peer); // the chunk arrived: send the next at once
        }
    }

    /**
     * Commits the highest entry that is on a majority and is from the current term (§5.4.2). Entries
     * of earlier terms are never counted directly; they are committed as the prefix of such an entry.
     */
    private void advanceCommitIndex() {
        if (role != Role.LEADER) {
            return;
        }
        long term = state.currentTerm();
        for (long n = raftLog.lastIndex(); n > commitIndex; n--) {
            if (raftLog.termAt(n) != term) {
                break; // terms only go down from here: nothing below may be counted (Figure 8)
            }
            int replicas = 1; // this leader: its entries are fsync'd before they are sent
            for (String peer : peerIds) {
                if (matchIndex.get(peer) >= n) {
                    replicas++;
                }
            }
            if (replicas >= majority) {
                commitIndex = n;
                applyCommitted();
                return;
            }
        }
    }

    /** Applies entries up to the commit index, in order, and completes the proposals waiting for them. */
    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            LogEntry entry = raftLog.entry(lastApplied + 1);
            boolean existed = stateMachine.apply(entry);
            lastApplied = entry.index();
            CompletableFuture<Applied> proposal = pending.remove(entry.index());
            if (proposal != null) {
                proposal.complete(new Applied(entry.index(), existed));
            }
        }
        publishedCommitIndex = commitIndex;
        publishedLastApplied = lastApplied;
        if (!pendingReads.isEmpty()) {
            confirmReads();
        }
        maybeTakeSnapshot();
    }

    private void failPending(String reason) {
        List<CompletableFuture<Applied>> waiting = new ArrayList<>(pending.values());
        pending.clear();
        for (CompletableFuture<Applied> proposal : waiting) {
            proposal.completeExceptionally(new OutcomeUnknownException(reason));
        }
    }

    // ---- elections: responses ----

    private void onVoteResponse(String peer, long electionTerm, RequestVoteResponse response, Throwable error) {
        if (stopped) {
            return;
        }
        if (error != null) {
            log.debug("node {}: RequestVote to {} failed: {}", selfId, peer, error.toString());
            return; // the election timeout covers lost votes
        }
        try {
            if (stepDownIfNewerTerm(response.getTerm())) {
                return;
            }
        } catch (IOException e) {
            failStop(e);
            return;
        }
        // A vote counts only for the round it was asked in: not after we won, lost, or moved on.
        if (role != Role.CANDIDATE || state.currentTerm() != electionTerm || !response.getVoteGranted()) {
            return;
        }
        // Counted as a Set of peers. Each peer gets one RequestVote per term and a call has at most one
        // response, so a counter would behave the same today; if RequestVote retries are ever added
        // within a round, add a test where the same peer grants twice.
        votesReceived.add(peer);
        if (votesReceived.size() >= majority) {
            becomeLeader();
        }
    }

    private void onPreVoteResponse(String peer, long round, RequestVoteResponse response, Throwable error) {
        if (stopped) {
            return;
        }
        if (error != null) {
            log.debug("node {}: PreVote to {} failed: {}", selfId, peer, error.toString());
            return; // the election timeout starts another round
        }
        // A PreVote reply never changes our term or role, even if it carries a higher term: only real
        // RPCs do that. We learn the newer term from the leader's next heartbeat or a real RequestVote.
        if (role != Role.PRE_CANDIDATE || round != preVoteRound || !response.getVoteGranted()) {
            return;
        }
        // Counted as a Set of peers, like real votes (see onVoteResponse): one PreVote per peer per round.
        votesReceived.add(peer);
        if (votesReceived.size() >= majority) {
            try {
                becomeCandidate();
            } catch (IOException e) {
                failStop(e);
            }
        }
    }

    /** Any message from a newer term: adopt it and follow, leader still unknown. */
    private boolean stepDownIfNewerTerm(long term) throws IOException {
        if (term <= state.currentTerm()) {
            return false;
        }
        state.advanceTerm(term);
        becomeFollower(null);
        return true;
    }

    /**
     * Sends one RPC and hands its outcome to {@code onResult} on the Raft thread. A transport that
     * throws instead of returning a failed future is treated the same way.
     */
    private <R> void send(Supplier<CompletableFuture<R>> call,
            BiConsumer<R, Throwable> onResult) {
        CompletableFuture<R> future;
        try {
            future = call.get();
        } catch (RuntimeException e) {
            future = CompletableFuture.failedFuture(e);
        }
        future.whenComplete((response, error) -> scheduler.execute(() -> onResult.accept(response, error)));
    }

    // ---- lifecycle helpers ----

    private boolean running(CompletableFuture<?> reply) {
        if (started && !stopped) {
            return true;
        }
        reply.completeExceptionally(new IllegalStateException("node " + selfId + " is not running"));
        return false;
    }

    private void failStop(Exception e) {
        if (e instanceof IOException) {
            log.error("node {} could not persist its Raft state and is stopping", selfId, e);
        } else {
            log.error("node {} found its Raft state inconsistent and is stopping", selfId, e);
        }
        stopNow("node " + selfId + " stopped after an error: " + e);
    }

    private void stopNow(String reason) {
        boolean wasRunning = !stopped;
        stopped = true;
        if (wasRunning) {
            statusListener.stopped();
        }
        cancelElectionTimer();
        cancelHeartbeatTimer();
        failBatch(new IllegalStateException(reason));
        failPending(reason);
        failReads(new IllegalStateException(reason));
    }

    private void publishStatus() {
        RaftStatus next = new RaftStatus(role, state.currentTerm(), Optional.ofNullable(leaderId));
        if (!next.equals(status)) {
            status = next;
            statusListener.statusChanged(next);
        }
    }

    private void logRoleChange() {
        log.info("node {} became {} in term {}", selfId, role, state.currentTerm());
    }
}
