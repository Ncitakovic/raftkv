package io.github.ncitakovic.raftkv.raft;

import io.github.ncitakovic.raftkv.api.v1.AppendEntriesRequest;
import io.github.ncitakovic.raftkv.api.v1.AppendEntriesResponse;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotRequest;
import io.github.ncitakovic.raftkv.api.v1.InstallSnapshotResponse;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteRequest;
import io.github.ncitakovic.raftkv.api.v1.RequestVoteResponse;
import io.github.ncitakovic.raftkv.log.Command;
import io.github.ncitakovic.raftkv.log.LogEntry;
import io.github.ncitakovic.raftkv.log.RaftLog;
import io.github.ncitakovic.raftkv.store.KvStateMachine;
import io.github.ncitakovic.raftkv.store.KvStore;
import io.github.ncitakovic.raftkv.store.RaftKvStore;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.random.RandomGenerator;
import java.util.stream.Collectors;

/**
 * Several {@link RaftNode}s in one JVM, on one {@link FakeScheduler} clock, connected by a
 * simulated in-memory network. Everything is driven by one seed: message delays and every node's
 * election timeouts. The same seed always replays the same run, so a failing seed can be debugged.
 *
 * <p><b>Network.</b> Each request and each response takes a random 1–10 ms (or a fixed delay, for a
 * test that needs exact timing). A message to a node that is down, or over a link that is cut, fails
 * (like a refused connection); a response is also lost if the link is cut or the sender restarted
 * while it was in flight. {@link #blockRequests} fails requests in one direction only, like a peer
 * whose old connection to a restarted node is still stuck while the restarted node's own new
 * connections work. Nodes never share objects: they only see each other's protobuf messages.
 *
 * <p><b>Hostile network</b> ({@link Network#HOSTILE}, milestone 4). On top of that, a seeded share of
 * messages (requests and responses alike) takes 200–2000 ms, longer than the election timeout, so
 * messages are also reordered across rounds and terms; and a share of requests is delivered twice,
 * the copy later, as if sent twice: the receiver handles both, and whichever response arrives first
 * goes to the caller. There is no RPC deadline, unlike {@code GrpcRaftTransport}: Raft must be safe on
 * a fully asynchronous network. {@link #holdResponses} keeps responses back until
 * {@link #releaseHeldResponses}, to force a late response at an exact moment.
 *
 * <p><b>Crash and restart.</b> {@link #crash} stops a node and drops it from the network. {@link #start}
 * after a crash creates a new {@link RaftNode} and {@link PersistentState} over the <i>same</i> data
 * directory, so the node remembers everything it had <i>written</i>. This is a process crash, not a
 * power loss: bytes that were written but never fsync'd survive it too, so the simulation cannot catch
 * a missing fsync (DESIGN 5.5).
 *
 * <p><b>Clients.</b> {@link #propose} sends a command to one node, as a client would. Every write that
 * completes successfully is recorded as <i>acknowledged</i>.
 * {@link #read} reads through ReadIndex, as the client API does; {@link #store} gives the client API's
 * own store, for tests that record a client history.
 *
 * <p><b>Invariants checked after every task</b> (every timer, RPC and response; Raft paper, Figure 3):
 *
 * <ul>
 *   <li><b>Election Safety</b>: at most one leader per term, over the whole history, not only at one
 *       instant. Two nodes that are leader of the same term at different times are caught too.
 *   <li><b>Terms never decrease</b> for a node, including across restarts.
 *   <li><b>Log Matching</b>: if two running nodes hold an entry with the same index and term, their
 *       logs are identical up to that index.
 *   <li><b>Committed entries never change</b>: every entry at or below any node's commit index is
 *       recorded, and no node may ever report a different entry as committed at that index.
 *   <li><b>State Machine Safety</b>: every entry a node applies is the committed entry at its index.
 *   <li><b>Leader Completeness</b>: every leader's log holds every committed entry.
 *   <li><b>Acknowledged writes are committed</b>: a write a client was told succeeded is the
 *       committed entry at its index, so by the rules above it can never disappear.
 *   <li><b>Reads are linearizable</b>: a read that succeeds has a read index at or above every write
 *       acknowledged before it was sent, and the state machine it reads has applied that index.
 *   <li><b>No node stops itself</b>: a {@link RaftNode} stops when it finds its state inconsistent or
 *       cannot write. The disk never fails here, so that is a bug; to the others the node would only
 *       look unreachable, and a run could pass without it.
 * </ul>
 */
final class SimulatedCluster implements AutoCloseable {

    static final int MIN_DELAY_MS = 1;
    static final int MAX_DELAY_MS = 10;

    private final Path baseDir;
    private final List<String> ids;
    private RaftConfig config = RaftConfig.defaults();
    private final FakeScheduler scheduler = new FakeScheduler();
    private final SplittableRandom networkRandom;
    private final Integer fixedDelayMs; // null = random delays
    private final Map<String, SplittableRandom> nodeRandoms = new HashMap<>();

    private final Map<String, Member> running = new LinkedHashMap<>();
    private final Map<String, Integer> incarnations = new HashMap<>();
    private final Set<Set<String>> cutLinks = new HashSet<>();
    private final Set<List<String>> blockedRequests = new HashSet<>(); // [from, to]
    private final Set<List<String>> heldResponseLinks = new HashSet<>(); // [responder, caller]
    private final List<Runnable> heldResponses = new ArrayList<>();
    private final Map<List<String>, Long> slowResponseLinks = new HashMap<>(); // [responder, caller] -> extra ms
    private Network network = Network.CALM;
    // Off only for mutation checks by hand (-Dsim.invariants=off): shows what client histories alone reveal.
    private boolean invariantsOn = !"off".equals(System.getProperty("sim.invariants"));

    private final TreeMap<Long, Set<String>> leadersByTerm = new TreeMap<>();
    private final Map<String, Long> highestTermSeen = new HashMap<>();
    // Every entry known to be committed, by index; and what each node has checked of it so far.
    private final TreeMap<Long, LogEntry> committed = new TreeMap<>();
    // The term in which each committed entry was first seen committed (the committing leader's term).
    private final Map<Long, Long> committedInTerm = new HashMap<>();
    private final Map<String, Long> checkedCommitIndex = new HashMap<>();
    private final List<Map.Entry<String, LogEntry>> recentlyApplied = new ArrayList<>();
    private final List<Restored> recentlyRestored = new ArrayList<>();
    private String startingNode; // set while a node runs its start task: a restore then is a restart
    private int snapshotsRestoredOnStart;
    private int snapshotsInstalled;

    /** A state machine restored from a snapshot: by a restart or by InstallSnapshot. */
    private record Restored(String id, long index, byte[] data) {}
    private final TreeMap<Long, Command> acknowledged = new TreeMap<>();
    private final List<Map.Entry<Long, Command>> newlyAcknowledged = new ArrayList<>();
    private final List<String> readViolations = new ArrayList<>();
    private final List<String> stoppedThemselves = new ArrayList<>();

    /**
     * How hostile the network is.
     *
     * @param longDelayChance share of messages delayed {@code longDelayMinMs}–{@code longDelayMaxMs}
     * @param duplicateChance share of requests delivered a second time
     */
    record Network(String name, double longDelayChance, int longDelayMinMs, int longDelayMaxMs,
            double duplicateChance) {
        /** Every message takes 1–10 ms; nothing is duplicated. */
        static final Network CALM = new Network("calm", 0, 0, 0, 0);
        /** 5% of messages take 200–2000 ms; 5% of requests are delivered twice. */
        static final Network HOSTILE = new Network("hostile", 0.05, 200, 2_000, 0.05);

        @Override
        public String toString() {
            return name;
        }
    }

    private record Member(RaftNode node, PersistentState state, RaftLog raftLog, KvStateMachine stateMachine) {}

    SimulatedCluster(Path baseDir, List<String> ids, long seed) {
        this(baseDir, ids, seed, null);
    }

    /** Every message takes exactly {@code fixedDelayMs}; election timeouts are still seeded. */
    SimulatedCluster(Path baseDir, List<String> ids, long seed, Integer fixedDelayMs) {
        this.baseDir = baseDir;
        this.ids = List.copyOf(ids);
        this.fixedDelayMs = fixedDelayMs;
        SplittableRandom root = new SplittableRandom(seed);
        this.networkRandom = root.split();
        for (String id : this.ids) {
            nodeRandoms.put(id, root.split());
        }
        scheduler.afterEachTask(() -> {
            if (invariantsOn) {
                checkInvariants();
            }
        });
    }


    /**
     * Turns snapshots on for nodes started from now on: every {@code threshold} applied entries, sent
     * in chunks of {@code chunkBytes}. The snapshot writer runs 1–5 ms later on the same clock; if the
     * node crashes before that, the write never happens.
     */
    SimulatedCluster withSnapshots(long threshold, int chunkBytes) {
        config = config.withSnapshotThreshold(threshold).withSnapshotChunkBytes(chunkBytes);
        return this;
    }

    // ---- lifecycle ----

    void startAll() {
        ids.forEach(this::start);
    }

    /** Starts {@code id}, or restarts it after a crash, over its own data directory. */
    void start(String id) {
        start(id, null);
    }

    /**
     * Starts {@code id} with a fixed first election timeout, to make two nodes time out at the same
     * instant. Later timeouts come from the seeded random source as usual.
     */
    void start(String id, Long firstElectionTimeoutMs) {
        if (running.containsKey(id)) {
            throw new IllegalStateException(id + " is already running");
        }
        PersistentState state;
        RaftLog raftLog;
        try {
            state = PersistentState.open(baseDir.resolve(id));
            raftLog = RaftLog.open(baseDir.resolve(id).resolve("raft-log"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        RandomGenerator random = nodeRandoms.get(id);
        if (firstElectionTimeoutMs != null) {
            random = new FirstValueThen(firstElectionTimeoutMs, random);
        }
        List<String> peers = ids.stream().filter(p -> !p.equals(id)).toList();
        // The state machine starts empty on every start and is rebuilt from the log, as in production.
        KvStateMachine stateMachine = new KvStateMachine();
        StateMachine recording = new StateMachine() {
            @Override
            public boolean apply(LogEntry entry) {
                recentlyApplied.add(Map.entry(id, entry));
                return stateMachine.apply(entry);
            }

            @Override
            public SnapshotEncoder snapshot() {
                return stateMachine.snapshot();
            }

            @Override
            public void restore(long lastIncludedIndex, byte[] data) {
                stateMachine.restore(lastIncludedIndex, data);
                recentlyRestored.add(new Restored(id, lastIncludedIndex, data.clone()));
                if (id.equals(startingNode)) {
                    snapshotsRestoredOnStart++;
                } else {
                    snapshotsInstalled++;
                }
            }
        };
        int incarnation = incarnations.merge(id, 1, Integer::sum);
        Executor snapshotWriter = task -> scheduler.schedule(Duration.ofMillis(networkRandom.nextInt(1, 6)), () -> {
            if (running.containsKey(id) && incarnations.get(id) == incarnation) {
                task.run();
            }
        });
        RaftNode node = new RaftNode(id, peers, state, raftLog, recording, new NodeTransport(id), scheduler,
                random, config, SnapshotStore.inDirectory(baseDir.resolve(id)), snapshotWriter);
        node.setStatusListener(new StatusListener() {
            @Override
            public void statusChanged(RaftStatus status) {}

            @Override
            public void stopped() {
                if (running.containsKey(id)) { // crash() removes the node before it stops it
                    stoppedThemselves.add(id);
                }
            }
        });
        checkedCommitIndex.put(id, 0L); // the commit index starts at 0 again after a restart
        running.put(id, new Member(node, state, raftLog, stateMachine));
        startingNode = id;
        node.start();
        scheduler.runPending();
        startingNode = null;
    }

    /** How many times a node restored a snapshot when it started. */
    int snapshotsRestoredOnStart() {
        return snapshotsRestoredOnStart;
    }

    /** How many snapshots followers installed from a leader (InstallSnapshot). */
    int snapshotsInstalled() {
        return snapshotsInstalled;
    }

    /** Kills {@code id}: its timers stop and it no longer sends or receives anything. */
    void crash(String id) {
        Member member = running.remove(id);
        if (member == null) {
            throw new IllegalStateException(id + " is not running");
        }
        member.node().stop();
        scheduler.runPending();
        closeLog(member);
    }

    /** Stops every running node and closes its log (the temp directory can then be deleted on Windows). */
    @Override
    public void close() {
        for (String id : List.copyOf(running.keySet())) {
            crash(id);
        }
    }

    private static void closeLog(Member member) {
        try {
            member.raftLog().close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ---- network faults ----

    void disconnect(String a, String b) {
        cutLinks.add(Set.of(a, b));
    }

    /** Cuts every link between {@code id} and the other nodes. */
    void isolate(String id) {
        ids.stream().filter(other -> !other.equals(id)).forEach(other -> disconnect(id, other));
    }

    /** Requests from {@code from} to {@code to} fail; requests the other way, and their replies, work. */
    void blockRequests(String from, String to) {
        blockedRequests.add(List.of(from, to));
    }

    /**
     * Responses from {@code responder} to {@code caller} take {@code extraMs} longer, until
     * {@link #healAll}; those already on their way then still arrive late. Requests are not affected.
     */
    void slowResponses(String responder, String caller, long extraMs) {
        slowResponseLinks.put(List.of(responder, caller), extraMs);
    }

    void healAll() {
        cutLinks.clear();
        blockedRequests.clear();
        slowResponseLinks.clear();
    }

    /** Sets how hostile the network is from now on; messages already in flight keep their delay. */
    void network(Network network) {
        this.network = network;
    }

    /**
     * Responses from {@code responder} to {@code caller} are held back, as if very slow, until
     * {@link #releaseHeldResponses}. Requests are not affected.
     */
    void holdResponses(String responder, String caller) {
        heldResponseLinks.add(List.of(responder, caller));
    }

    /** Sends every held response on now (each with a normal delay), and stops holding. */
    void releaseHeldResponses() {
        heldResponseLinks.clear();
        List<Runnable> release = List.copyOf(heldResponses);
        heldResponses.clear();
        release.forEach(Runnable::run);
    }

    /**
     * Sends the oldest held response on now and another every {@code everyMs}, until none is left:
     * very slow answers that keep arriving. New responses on the link are still held.
     */
    void trickleHeldResponses(long everyMs) {
        if (heldResponses.isEmpty()) {
            return;
        }
        heldResponses.removeFirst().run();
        schedule(everyMs, () -> trickleHeldResponses(everyMs));
    }

    /** Number of responses held back so far. */
    int heldResponseCount() {
        return heldResponses.size();
    }

    private boolean connected(String a, String b) {
        return !cutLinks.contains(Set.of(a, b));
    }

    // ---- time ----

    void run(long ms) {
        scheduler.advance(ms);
    }

    /** Runs {@code task} on the cluster's clock after {@code ms}, like a client's timer. */
    Cancellable schedule(long ms, Runnable task) {
        return scheduler.schedule(Duration.ofMillis(ms), task);
    }

    long now() {
        return scheduler.now();
    }

    /**
     * Runs until the nodes in {@code group} agree on one leader: exactly one of them is LEADER, and
     * all others are its followers in the same term. Fails after {@code maxMs} of simulated time.
     */
    String awaitStableLeader(Collection<String> group, long maxMs) {
        long deadline = now() + maxMs;
        while (true) {
            Optional<String> leader = agreedLeader(group);
            if (leader.isPresent()) {
                return leader.get();
            }
            if (now() >= deadline) {
                throw new AssertionError("No agreed leader among " + group + " after " + maxMs + " ms: " + describe());
            }
            run(5);
        }
    }

    String awaitStableLeader(long maxMs) {
        return awaitStableLeader(running.keySet(), maxMs);
    }

    private Optional<String> agreedLeader(Collection<String> group) {
        List<String> leaders = new ArrayList<>();
        for (String id : group) {
            Member m = running.get(id);
            if (m != null && m.node().status().role() == Role.LEADER) {
                leaders.add(id);
            }
        }
        if (leaders.size() != 1) {
            return Optional.empty();
        }
        String leader = leaders.getFirst();
        long term = status(leader).term();
        for (String id : group) {
            if (id.equals(leader)) {
                continue;
            }
            RaftStatus s = status(id);
            if (s.role() != Role.FOLLOWER || s.term() != term || !s.leaderId().equals(Optional.of(leader))) {
                return Optional.empty();
            }
        }
        return Optional.of(leader);
    }

    // ---- inspection ----

    RaftStatus status(String id) {
        Member m = running.get(id);
        if (m == null) {
            throw new IllegalStateException(id + " is not running");
        }
        return m.node().status();
    }

    PersistentState state(String id) {
        return running.get(id).state();
    }

    RaftNode node(String id) {
        return running.get(id).node();
    }

    List<String> ids() {
        return ids;
    }

    boolean isRunning(String id) {
        return running.containsKey(id);
    }

    List<String> runningIds() {
        return List.copyOf(running.keySet());
    }

    /** Every node that was ever leader, by term. */
    Map<Long, Set<String>> leadersByTerm() {
        return leadersByTerm;
    }

    /** The highest term that has had a leader so far (0 if none). */
    long highestLeaderTerm() {
        return leadersByTerm.isEmpty() ? 0 : leadersByTerm.lastKey();
    }

    /** Lets a test run RPCs it sends itself to completion. */
    void runPending() {
        scheduler.runPending();
    }

    String describe() {
        return "t=" + now() + "ms " + running.entrySet().stream()
                .map(e -> e.getKey() + "=" + e.getValue().node().status()
                        + "/log " + e.getValue().raftLog().lastIndex() + "@" + e.getValue().raftLog().lastTerm()
                        + "/commit " + e.getValue().node().commitIndex())
                .collect(Collectors.joining(", ", "{", "}"))
                + " leadersByTerm=" + leadersByTerm;
    }

    /** Steps the clock 1 ms at a time until {@code condition} holds; fails after {@code maxMs}. */
    void runUntil(String what, BooleanSupplier condition, long maxMs) {
        long deadline = now() + maxMs;
        while (!condition.getAsBoolean()) {
            if (now() >= deadline) {
                throw new AssertionError("Not reached after " + maxMs + " ms: " + what + "; " + describe());
            }
            run(1);
        }
    }

    // ---- clients ----

    /**
     * Sends {@code command} to {@code id}, as a client would. If the future completes successfully, the
     * write is recorded as acknowledged and checked to be committed.
     */
    CompletableFuture<Applied> propose(String id, Command command) {
        CompletableFuture<Applied> result = node(id).propose(command);
        // Checked after the task that completes it, once that task's commits are recorded.
        result.thenAccept(applied -> newlyAcknowledged.add(Map.entry(applied.index(), command)));
        return result;
    }

    /**
     * Proposes {@code command} to the current leader of {@code group} and runs until it is applied.
     *
     * @return its index
     */
    long write(Collection<String> group, Command command, long maxMs) {
        String leader = awaitStableLeader(group, maxMs);
        CompletableFuture<Applied> result = propose(leader, command);
        runUntil("write " + command + " via " + leader + " applied", result::isDone, maxMs);
        return result.join().index();
    }

    /**
     * Reads {@code key} on {@code id} through ReadIndex, as the client API does. When it succeeds, it is
     * checked against every write acknowledged before this call.
     */
    CompletableFuture<Optional<byte[]>> read(String id, String key) {
        long acknowledgedBefore = Math.max(
                acknowledged.isEmpty() ? 0 : acknowledged.lastKey(),
                newlyAcknowledged.stream().mapToLong(Map.Entry::getKey).max().orElse(0));
        KvStateMachine stateMachine = stateMachine(id);
        return node(id).readIndex().thenApply(readIndex -> {
            if (readIndex < acknowledgedBefore) {
                readViolations.add("read on " + id + " has read index " + readIndex + " below the acknowledged write "
                        + acknowledgedBefore);
            }
            if (stateMachine.lastApplied() < readIndex) {
                readViolations.add("read on " + id + " completed at read index " + readIndex + " but only "
                        + stateMachine.lastApplied() + " is applied");
            }
            return stateMachine.get(key);
        });
    }

    /**
     * The client-facing store on {@code id}, exactly as the gRPC service uses it ({@link RaftKvStore}).
     * Its reads are not checked by the read invariant above, only by whatever checks the client's
     * history; for writes use {@link #propose}, so they are recorded as acknowledged.
     */
    KvStore store(String id) {
        return new RaftKvStore(node(id), stateMachine(id));
    }

    /** Writes acknowledged to a client so far, by index. */
    Map<Long, Command> acknowledged() {
        return acknowledged;
    }

    /** Entries known to be committed so far, by index. */
    Map<Long, LogEntry> committed() {
        return committed;
    }

    RaftLog log(String id) {
        return running.get(id).raftLog();
    }

    KvStateMachine stateMachine(String id) {
        return running.get(id).stateMachine();
    }

    // ---- invariants ----

    private void checkInvariants() {
        if (!stoppedThemselves.isEmpty()) {
            throw new AssertionError("Stopped after an error (see the log): " + stoppedThemselves + ": " + describe());
        }
        checkElectionSafetyAndTerms();
        checkLogMatching(); // first: the checks below rely on logs that match
        checkCommittedEntries();
        checkLeaderCompleteness();
    }

    /**
     * Records each node's newly committed entries and checks that none contradicts what was already
     * known to be committed; then that every entry applied since the last check is the committed one.
     */
    private void checkCommittedEntries() {
        for (var e : running.entrySet()) {
            String id = e.getKey();
            RaftLog log = e.getValue().raftLog();
            long commitIndex = e.getValue().node().commitIndex();
            long base = log.baseIndex();
            if (base > checkedCommitIndex.get(id) && base <= commitIndex && committed.containsKey(base)
                    && committed.get(base).term() != log.baseTerm()) {
                throw new AssertionError(id + " has a snapshot at " + base + " of term " + log.baseTerm()
                        + " but the committed entry there is " + committed.get(base) + ": " + describe());
            }
            // Entries up to the base are in the snapshot, checked when it is restored (below).
            for (long i = Math.max(checkedCommitIndex.get(id), base) + 1; i <= commitIndex; i++) {
                LogEntry entry = log.entry(i);
                LogEntry known = committed.putIfAbsent(i, entry);
                if (known == null) {
                    committedInTerm.put(i, e.getValue().node().status().term());
                }
                if (known != null && !known.equals(entry)) {
                    throw new AssertionError("Committed entry " + i + " changed: " + known + " was committed, now " + id
                            + " has " + entry + " committed: " + describe());
                }
            }
            checkedCommitIndex.put(id, Math.max(checkedCommitIndex.get(id), commitIndex));
        }
        for (Map.Entry<String, LogEntry> applied : recentlyApplied) {
            LogEntry entry = applied.getValue();
            if (!entry.equals(committed.get(entry.index()))) {
                throw new AssertionError(applied.getKey() + " applied " + entry + " but the committed entry is "
                        + committed.get(entry.index()) + ": " + describe());
            }
        }
        recentlyApplied.clear();
        for (Restored restored : recentlyRestored) {
            checkRestoredState(restored);
        }
        recentlyRestored.clear();
        for (Map.Entry<Long, Command> ack : newlyAcknowledged) {
            LogEntry entry = committed.get(ack.getKey());
            if (entry == null || !entry.command().equals(ack.getValue())) {
                throw new AssertionError("Write acknowledged at index " + ack.getKey() + " is not the committed entry"
                        + " there (" + entry + "): " + describe());
            }
            acknowledged.put(ack.getKey(), ack.getValue());
        }
        newlyAcknowledged.clear();
        if (!readViolations.isEmpty()) {
            throw new AssertionError("Read not linearizable: " + readViolations + ": " + describe());
        }
    }

    /**
     * State Machine Safety for a snapshot: the restored state is exactly what applying the committed
     * entries up to its index gives.
     */
    private void checkRestoredState(Restored restored) {
        KvStateMachine expected = new KvStateMachine();
        for (long i = 1; i <= restored.index(); i++) {
            LogEntry entry = committed.get(i);
            if (entry == null) {
                throw new AssertionError(restored.id() + " restored a snapshot at " + restored.index()
                        + " but entry " + i + " was never seen committed: " + describe());
            }
            expected.apply(entry);
        }
        if (!Arrays.equals(expected.snapshot().encode(), restored.data())) {
            throw new AssertionError(restored.id() + " restored a snapshot at " + restored.index()
                    + " that differs from the committed entries up to it: " + describe());
        }
    }

    /** Two running nodes whose logs share an (index, term) are identical up to that index. */
    private void checkLogMatching() {
        List<Member> members = List.copyOf(running.values());
        for (int a = 0; a < members.size(); a++) {
            for (int b = a + 1; b < members.size(); b++) {
                RaftLog x = members.get(a).raftLog();
                RaftLog y = members.get(b).raftLog();
                // Below the higher of the two bases one log has only its snapshot: nothing to compare.
                long low = Math.max(x.baseIndex(), y.baseIndex());
                long i = Math.min(x.lastIndex(), y.lastIndex());
                while (i > low && x.termAt(i) != y.termAt(i)) {
                    i--;
                }
                if (i < low || x.termAt(i) != y.termAt(i)) {
                    continue; // no index past both bases where the terms agree (a base is committed: see above)
                }
                // i: the highest index where both logs hold an entry of the same term.
                for (long j = low + 1; j <= i; j++) {
                    if (!x.entry(j).equals(y.entry(j))) {
                        throw new AssertionError("Log Matching broken: " + members.get(a).node().status() + " and "
                                + members.get(b).node().status() + " agree on the term at index " + i
                                + " but differ at " + j + " (" + x.entry(j) + " vs " + y.entry(j) + "): " + describe());
                    }
                }
            }
        }
    }

    /**
     * A leader holds every entry committed in its term or an earlier one (Raft paper section 5.4). A deposed
     * leader of an older term that has not heard of a newer one yet may lack later entries: that is
     * allowed, because it cannot commit anything any more.
     */
    private void checkLeaderCompleteness() {
        for (var e : running.entrySet()) {
            RaftStatus s = e.getValue().node().status();
            if (s.role() != Role.LEADER) {
                continue;
            }
            RaftLog log = e.getValue().raftLog();
            for (LogEntry entry : committed.values()) {
                if (committedInTerm.get(entry.index()) > s.term()) {
                    continue;
                }
                if (entry.index() < log.baseIndex()) {
                    continue; // in its snapshot, checked when restored
                }
                if (entry.index() == log.baseIndex()) {
                    if (log.baseTerm() != entry.term()) {
                        throw new AssertionError("Leader " + e.getKey() + " has a snapshot of term " + log.baseTerm()
                                + " at committed entry " + entry + ": " + describe());
                    }
                    continue;
                }
                if (entry.index() > log.lastIndex() || !log.entry(entry.index()).equals(entry)) {
                    throw new AssertionError("Leader " + e.getKey() + " lacks committed entry " + entry + ": " + describe());
                }
            }
        }
    }

    private void checkElectionSafetyAndTerms() {
        for (var e : running.entrySet()) {
            String id = e.getKey();
            RaftStatus s = e.getValue().node().status();
            long previous = highestTermSeen.getOrDefault(id, 0L);
            if (s.term() < previous) {
                throw new AssertionError("Term of " + id + " went back from " + previous + " to " + s.term()
                        + ": " + describe());
            }
            highestTermSeen.put(id, s.term());
            if (s.role() == Role.LEADER) {
                Set<String> leaders = leadersByTerm.computeIfAbsent(s.term(), t -> new TreeSet<>());
                leaders.add(id);
                if (leaders.size() > 1) {
                    throw new AssertionError("Two leaders in term " + s.term() + ": " + leaders + " at " + describe());
                }
            }
        }
    }

    // ---- simulated network ----

    private int delay() {
        int delay = fixedDelayMs != null ? fixedDelayMs : networkRandom.nextInt(MIN_DELAY_MS, MAX_DELAY_MS + 1);
        // No extra draws on a calm network, so the runs of milestones 2 and 3 replay unchanged.
        if (network.longDelayChance() > 0 && networkRandom.nextDouble() < network.longDelayChance()) {
            delay = networkRandom.nextInt(network.longDelayMinMs(), network.longDelayMaxMs() + 1);
        }
        return delay;
    }

    private boolean duplicate() {
        return network.duplicateChance() > 0 && networkRandom.nextDouble() < network.duplicateChance();
    }

    /**
     * Delivers one RPC from {@code from} to {@code to} after a network delay, and its response back
     * after another. All of it runs on the scheduler, like everything else in the simulation.
     */
    private <R> CompletableFuture<R> deliver(String from, String to, Function<RaftNode, CompletableFuture<R>> call) {
        CompletableFuture<R> result = new CompletableFuture<>();
        int senderIncarnation = incarnations.get(from);
        sendRequest(from, to, call, result, senderIncarnation, true);
        if (duplicate()) {
            sendRequest(from, to, call, result, senderIncarnation, false);
        }
        return result;
    }

    /**
     * One copy of a request. Only the original reports failures to the caller; a duplicate that cannot
     * be delivered, or whose response is lost, simply vanishes. The first response to arrive wins.
     */
    private <R> void sendRequest(String from, String to, Function<RaftNode, CompletableFuture<R>> call,
            CompletableFuture<R> result, int senderIncarnation, boolean original) {
        scheduler.schedule(Duration.ofMillis(delay()), () -> {
            Member target = running.get(to);
            if (target == null || !connected(from, to) || blockedRequests.contains(List.of(from, to))) {
                if (original) {
                    result.completeExceptionally(new IOException(to + " is unreachable from " + from));
                }
                return;
            }
            call.apply(target.node()).whenComplete((response, error) -> {
                long extraMs = slowResponseLinks.getOrDefault(List.of(to, from), 0L);
                Runnable send = () -> scheduler.schedule(Duration.ofMillis(delay() + extraMs), () -> {
                    if (error != null) {
                        if (original) {
                            result.completeExceptionally(error);
                        }
                    } else if (!connected(from, to) || !running.containsKey(from)
                            || incarnations.get(from) != senderIncarnation) {
                        if (original) {
                            result.completeExceptionally(new IOException("response from " + to + " was lost"));
                        }
                    } else {
                        result.complete(response);
                    }
                });
                if (heldResponseLinks.contains(List.of(to, from))) {
                    heldResponses.add(send);
                } else {
                    send.run();
                }
            });
        });
    }

    private final class NodeTransport implements RaftTransport {
        private final String from;

        NodeTransport(String from) {
            this.from = from;
        }

        @Override
        public CompletableFuture<RequestVoteResponse> requestVote(String peerId, RequestVoteRequest request) {
            return deliver(from, peerId, node -> node.onRequestVote(request));
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(String peerId, AppendEntriesRequest request) {
            return deliver(from, peerId, node -> node.onAppendEntries(request));
        }

        @Override
        public CompletableFuture<InstallSnapshotResponse> installSnapshot(String peerId, InstallSnapshotRequest request) {
            return deliver(from, peerId, node -> node.onInstallSnapshot(request));
        }
    }

    /** Returns {@code first} for the first draw, then delegates to {@code rest}. */
    private static final class FirstValueThen implements RandomGenerator {
        private final long first;
        private final RandomGenerator rest;
        private boolean used;

        FirstValueThen(long first, RandomGenerator rest) {
            this.first = first;
            this.rest = rest;
        }

        @Override
        public long nextLong(long origin, long bound) {
            if (!used) {
                used = true;
                return first;
            }
            return rest.nextLong(origin, bound);
        }

        @Override
        public long nextLong() {
            return rest.nextLong();
        }
    }
}
