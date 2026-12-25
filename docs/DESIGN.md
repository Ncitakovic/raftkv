# RaftKV design

This document describes what RaftKV does today, how Raft was added, and the trade-offs behind each decision. It is updated at every milestone.

## 1. Goals and non-goals

**Goals**

- **Linearizable writes.** Once a `Put` or `Delete` is acknowledged, every later read reflects it, even if nodes crash afterwards.
- **Availability under minority failure.** A cluster of `2f + 1` nodes keeps working with up to `f` nodes down or partitioned away (3 nodes tolerate 1 failure, 5 tolerate 2).
- **Understandable code.** Clarity is preferred over raw performance; every component is small enough to read in one sitting.
- **Tested under failure.** Correctness claims are backed by tests that kill nodes and cut network links.

**Non-goals (for now)**

- Multi-key transactions, sharding, or datasets larger than memory.
- Byzantine faults. Nodes are assumed to crash and restart, not to lie.
- Dynamic membership changes. Cluster size is fixed at startup.

## 2. Milestone 1: durable single node (done)

This section describes milestone 1 as it was built. Since then `RaftLog` has replaced `WriteAheadLog` and `RaftKvStore` has replaced `DurableKvStore` (§4.2), and group commit and snapshots have been added (§7). The durability promises below still hold; "Crash recovery" describes the current code.

### Write path

1. `KeyValueService` validates the request (non-empty key ≤ 1 KiB, value ≤ 1 MiB).
2. `DurableKvStore.write` takes a lock, so writes are serialized and get consecutive indexes.
3. `WriteAheadLog.append` writes the record and calls `fsync` (`FileChannel.force`).
4. The entry is applied to `KvStateMachine`.
5. Only then is the client answered.

Because step 3 finishes before step 5, **every acknowledged write is on disk**. This is the same guarantee a Raft node needs before it can answer a leader's `AppendEntries`.

### Read path

Reads come straight from the in-memory map in `KvStateMachine`. On a single node this is trivially up to date. In a cluster it is not; see §4.6.

### Log format

Each record is `[length:int][crc32:int][payload]`, and the payload is `[index:long][type:byte][keyLen:int][key][valueLen:int][value]`.

- **Length prefix**: lets recovery skip from record to record without parsing payloads.
- **CRC32 over the payload**: detects torn writes (a crash in the middle of a record) and bit rot.
- **Explicit index**: recovery checks that indexes are contiguous, so a missing or reordered record is caught instead of silently producing wrong state.

### Crash recovery

On open, records are replayed from the start. Replay stops at the first record that is incomplete, has an impossible length, or fails its checksum. What follows decides what that damage is:

- **No intact record after it: a torn tail.** The file is truncated there. This is safe because a record that failed to reach disk intact was never `fsync`'d, so it was never acknowledged.
- **An intact record after it: not a torn tail.** The damaged record was probably `fsync`'d and acknowledged, and so were the ones after it. The log refuses to open and the file is left as it is. The one exception is a batch (several records, one `fsync`) that lost a disk sector in a power failure while later sectors were written. A lost sector past the old end of the file reads as zeros, so if a sector of the damaged part is all zeros, the file is truncated like any torn tail.

Whatever is left is `fsync`'d before the log is used. A process killed between the write and the `fsync` leaves intact records that are only in the OS cache, and the node is about to report them as stored.

**Known limits.** Damage to the very last record looks the same as a torn write, so it is cut even if that record had been acknowledged. The same goes for damage to a record whose value holds a sector of zeros.

### Log vs. state machine

The log is the source of truth; the map is derived from it. `KvStateMachine.apply` rejects entries that are out of order or applied twice, and applying the same log always produces the same state (there's a test for this). That determinism is the core assumption of replicated state machines: if every node applies the same commands in the same order, every node ends up with the same data.

### Trade-offs taken

| Decision | Alternative | Why |
|---|---|---|
| `fsync` on every write | Group commit (batch several writes per `fsync`) | Simplest correct option. Group commit is a planned optimization once benchmarks exist. |
| One global write lock | Lock-free append queue | Raft also needs a single ordering of writes, so the lock costs little now. |
| Whole dataset in memory | LSM tree or B-tree on disk | Keeps the focus on consensus rather than storage engines. |
| Log grows forever | Snapshots + compaction | Planned for milestone 6; restart time grows with log size until then. |
| Custom binary log format | Protobuf-encoded records | Fixed layout makes torn-write detection trivial and keeps the log independent of the API schema. |

## 3. Milestone 2: leader election (done)

This section describes the code as it was at the end of milestone 2. The election rules are still these; later milestones changed the parts around them:

- `AppendEntries` replicates the log, and the last log index and term in a vote request are the real ones (milestone 3, section 4). In a log that a snapshot has emptied, they are those of the snapshot's last entry (section 7).
- A server without `RAFTKV_PEERS` is a one-member Raft cluster, and `DurableKvStore` is gone (section 4).
- `RAFTKV_PEERS` may list the node itself; `ClusterConfig` leaves that entry out instead of rejecting it (section 6).
- Check-quorum: a leader that no majority has answered for 300 ms steps down (section 7). So in scenario d of §3.5 the isolated leader no longer keeps its role until the partition heals.
- `ClusterElectionTest` has 8 scenarios, each with 50 seeds on a calm and on a hostile network: 800 runs (section 5).

New state on every node, **persisted before answering any RPC**: `currentTerm` and `votedFor`. If these were lost on restart, a node could vote twice in the same term and two leaders could be elected.

- Each node starts as a **follower** with a randomized election timeout (for example 150–300 ms).
- If it hears nothing from a leader before the timeout, it becomes a **candidate**: it increments `currentTerm`, votes for itself, and sends `RequestVote` to the others.
- A node grants its vote only if it hasn't voted in this term and the candidate's log is **at least as up to date** as its own (compare last log term, then last index). This rule is what stops a node with missing entries from becoming leader.
- A candidate with votes from a majority becomes **leader** and sends heartbeats (empty `AppendEntries`) to hold its position.
- Any RPC carrying a higher term makes the receiver step down to follower.

Randomized timeouts make split votes rare, and when one happens a new election with new random timeouts resolves it.

Planned node-to-node API (`raft.proto`): `RequestVote(term, candidateId, lastLogIndex, lastLogTerm) → (term, voteGranted)`.

### 3.1 Persistent term and vote (done)

`PersistentState` stores `currentTerm` and `votedFor` in a small file, `raft-state`.

**Why on disk, and before replying.** Take three nodes A, B and C. In term 5, A votes for B, and B now has 2 of 3 votes, so it becomes leader. If A's vote lived only in memory and A restarted, A would forget it, and could then vote for C in the same term 5. C would also have 2 of 3 votes, giving two leaders in one term (split brain). Writing the vote to disk before answering makes "at most one vote per term" survive restarts. A test (`restartedNodeCannotVoteTwiceInTheSameTerm`) reproduces exactly this scenario.

**Atomic overwrite.** The log is append-only, but this file is replaced on each change, and replacing it in place would leave a half-written file after a crash. Each update writes `raft-state.tmp`, fsyncs it, atomically renames it over `raft-state`, and fsyncs the directory. If any of these steps fails, the change fails and the node stops without replying (§3.4); only on Windows, which cannot open a directory to fsync it, is that last step skipped. The disk therefore always holds the complete old state or the complete new state. A leftover `.tmp` file at startup means the crash happened before the rename, so it is discarded and the old file is kept. A crash can also fall between the rename and the directory fsync, so a state file found at startup has its directory fsync'd before the node uses it.

**Corruption fails loudly.** The log may drop a torn tail record because it was never acknowledged. Here the reverse holds: silently resetting to "term 0, no vote" could let the node vote twice. A state file that fails its CRC32 check stops the node with an error instead.

**API.** `advanceTerm(t)` moves to a higher term and clears the vote; `voteFor(id)` records a vote, allowing a repeat for the same candidate but rejecting a different one; `startElection(self)` increments the term and votes for itself in a single atomic write, so a crash can never leave the node in a new term without its own vote recorded.

### 3.2 Node-to-node API (done)

[`raft.proto`](../src/main/proto/raft.proto) defines the `Raft` gRPC service that nodes use to talk to each other. It lives next to the client-facing `KeyValue` service in the same `raftkv.v1` package, but only cluster members call it.

- `RequestVote(term, candidate_id, last_log_index, last_log_term) → (term, vote_granted)`
- `AppendEntries(term, leader_id) → (term, success)`

Every response carries the receiver's `term`, so a node that is behind (a stale candidate or a deposed leader) learns about the newer term from any reply and steps down. Node IDs are strings, matching `votedFor` in `PersistentState`. Terms and indexes are `uint64`; index 0 and term 0 mean "empty log".

**`AppendEntries` is only a heartbeat for now.** Milestone 2 needs it to keep followers from starting elections, nothing more. The replication fields (`prev_log_index`, `prev_log_term`, `entries`, `leader_commit`) are documented in the proto as a comment and will be added as fields 3–6 in milestone 3. Adding fields later is backward compatible in protobuf, so nodes do not need a new API version.

This step only defines the messages and generates the Java stubs. The service is not implemented or registered on the server yet.

### 3.3 Vote rules (done)

`VoteHandler.handle` answers a `RequestVote` (Raft paper, Figure 2). It first rejects malformed requests (`term` 0 or an empty `candidate_id`, which is what proto3 produces when the field is missing) without touching any state, so a bad request can never use up this node's vote. Then:

1. **Stale term:** if the request's term is lower than `currentTerm`, refuse.
2. **Newer term:** if it is higher, move to that term first (`advanceTerm`, which clears the vote). The node stays in the new term even if it then refuses the vote.
3. **One vote per term:** refuse if this node already voted for a different candidate in this term. A repeated request from the same candidate is granted again, because the RPC may have been retried.
4. **Election restriction (§5.4.1):** grant only if the candidate's log is at least as up to date: the higher last log term wins, and with equal terms the longer (or equal) log wins.

A granted vote is fsync'd by `PersistentState` before `handle` returns. Every response carries the node's term after processing. The caller resets its election timer only when `vote_granted` is true. Log entries have no term yet, so the production constructor uses 0 as the last log term until milestone 3.

**Known follow-ups**

- One fsync for term and vote together: a higher-term request that is granted now costs two writes (`advanceTerm`, then `voteFor`). This is safe but slower; a combined atomic write, like `startElection`, is an optimization.
- Read the last log entry's index and term in a single call (milestone 3), so the two values always come from the same log state.

### 3.4 Leader election state machine (done)

`RaftNode` implements the FOLLOWER → CANDIDATE → LEADER diagram (Raft paper, Figure 4). `AppendEntries` is only a heartbeat; log replication comes in milestone 3.

**One thread, injected time.** Every change to Raft state runs as a task on a `Scheduler`, which runs tasks one at a time on a single thread. Incoming RPCs (`onRequestVote`, `onAppendEntries`) and the responses the `RaftTransport` returns as `CompletableFuture`s are all handed to that thread, so no locks are needed. The scheduler is also the only clock: production uses `ExecutorScheduler` (a single-threaded `ScheduledExecutorService`), while tests use a `FakeScheduler` whose time moves only when the test calls `advance(ms)`. Election timeouts come from an injected `RandomGenerator`, so tests know each timeout exactly. Other threads read a published, immutable `RaftStatus` (role, term, known leader).

- **Follower:** waits a random election timeout, 150–300 ms. The timer is reset **only** by a valid `AppendEntries` from the leader of the current term (or a newer one), or by granting a vote. A refused `RequestVote` or a stale `AppendEntries` does not reset it, so they cannot keep a node from noticing a dead leader.
- **Candidate:** `PersistentState.startElection` raises the term and records its own vote in one fsync'd write, before any `RequestVote` goes out. The request carries the last log index and term. Votes are counted only if they answer the current round (same term, still a candidate), so a late vote from an earlier round never counts. Without a majority, the next timeout starts a new round. (Since §3.6, every election is preceded by a PreVote round.)
- **Leader:** with a majority (its own vote included) it sends heartbeats to every peer at once, then every 50 ms. Votes that arrive after it won are ignored.
- **Stepping down:** any request or response with a higher term moves the node to that term (`advanceTerm`) and makes it a follower, cancelling the heartbeat timer. For an incoming `RequestVote`, `VoteHandler` may raise the term, so `RaftNode` compares `currentTerm` before and after; a vote can be refused and the node still steps down. A valid `AppendEntries` makes a candidate or leader a follower of its sender.
- **Timer on stepping down:** a candidate keeps its running election timer; a leader has none, so it gets a new one, or it would never start another election.

**Fail-stop on disk errors.** If the term or vote cannot be written, the node logs the error and stops: no reply is sent and no `RequestVote` goes out. Continuing without a durable vote could let it vote twice in one term. On a normal stop, `ExecutorScheduler.close` lets the running task finish instead of interrupting it, because an interrupted fsync would look like a disk error.

Role changes are logged as `node {id} became {ROLE} in term {term}`. A single-node cluster becomes leader on its own vote.

The gRPC `Raft` service, the gRPC `RaftTransport` and the wiring into `RaftKvServer` are in §3.7.

### 3.5 Cluster simulation tests (done)

`ClusterElectionTest` runs three `RaftNode`s in one JVM through `SimulatedCluster`: one `FakeScheduler` clock and an in-memory network in which every request and response takes a random 1–10 ms. A message to a node that is down, or over a cut link, fails like a refused connection. A crashed node is restarted as a new `RaftNode` over the **same data directory**, so it remembers only what it had fsync'd. One seed drives every message delay and election timeout, so a failing seed replays exactly.

**Invariants, checked after every simulated step** (every timer, RPC and response), not only at the end:

- **Election Safety:** at most one leader per term, across the whole run. Two nodes that lead the same term at different times are also caught.
- **Terms never decrease** for a node, including across restarts.

**Scenarios**, each run with 50 seeds (300 runs, about 20 s):

| | Scenario | Checks |
|---|---|---|
| a | Start 3 nodes | Exactly one leader that all agree on; no new election in the next 2 s |
| b | Crash the leader | The other two elect a new leader in a higher term; the old one restarts as a follower and the term does not change |
| c | Partition 1 + 2 | The pair keeps a leader; the lone node is never leader; after healing, one leader again |
| d | Isolate the leader, then heal | While cut off it still thinks it leads the old term (allowed and harmless); after healing it becomes a follower in the new term |
| e | Split vote | With the third node down, two nodes time out at the same instant, vote for themselves and refuse each other; term 1 has no leader and a later round elects one |
| f | Restart a voter | After a restart, a node that voted for the leader refuses a rival in the same term |

**The tests catch bugs.** With the "already voted for someone else" check removed from `VoteHandler`, 144 of the 300 runs fail, because `PersistentState.voteFor` still refuses a second vote and throws. With that guard removed as well, 126 runs fail on the invariant itself, for example `Two leaders in term 1: [b, c] at t=163ms`. Neither change was committed.

PreVote (§3.6) later changed scenarios c and e and added one more; the table there is current.

### 3.6 PreVote (done)

**Problem.** Running the cluster in Docker showed that restarting a stopped leader often moved leadership back to it. Docker drops a stopped container's address, so for 0.1–0.6 s after the restart the other nodes' connections to it were still stuck and no heartbeat reached it. Its first election timeout (150–300 ms) expired, it raised its term and asked for votes, and the healthy leader, seeing a higher term, stepped down. A node cut off by a partition did the same when it came back. Nothing unsafe happened, but every such return cost an election with no leader in between.

**Solution** (Ongaro, PhD thesis §9.6). When its election timeout expires, a node first becomes a **pre-candidate**. It sends `RequestVote` with `pre_vote = true` and `term = currentTerm + 1`, "would you vote for me?", without changing its own term or vote.

- **Receiver:** changes nothing (term, `votedFor`, election timer) and says yes only if (a) it has not heard a valid `AppendEntries` from a leader within the minimum election timeout (150 ms), and (b) the sender's log is at least as up to date as its own (the same check as a real vote). A leader always says no.
- **Sender:** with a majority of yeses (its own included) it becomes a candidate and runs a real election, which works exactly as before. Without a majority, the next timeout starts another PreVote round **in the same term**. A PreVote round is matched to its replies by a round counter, because the term does not change.
- **Replies do not move terms.** A PreVote reply carrying a higher term does not make the sender a follower; only real RPCs apply "higher term → follower". The sender learns the newer term from the leader's next heartbeat or from a real `RequestVote`. (etcd adopts the term from a refused PreVote reply; either choice is safe, because terms only affect safety through real votes.)
- **An older term is no reason to refuse.** The receiver does not compare the PreVote's term with its own. A node can be behind in terms but have the only log that can win; because replies do not move terms, refusing it would leave the cluster without a leader. Its PreVote passes, its real `RequestVote` is refused with the newer term, and it wins in a later round.
- **Real votes are unchanged.** `VoteHandler.handle` keeps the same rules and refuses a PreVote; `handlePreVote` writes nothing to disk.

**Why it works.** A node can now raise its term only if a majority would vote for it, which needs a majority that has lost contact with the leader. A restarted or reconnected node whose peers still hear the leader stays a pre-candidate in its old term until the leader's heartbeat reaches it, and then it follows. Rule (a) needs a clock, so `Scheduler` got `nowMillis()` (monotonic; `FakeScheduler` time in tests). `Role` got `PRE_CANDIDATE`, and the log shows `node {id} became PRE_CANDIDATE in term {term}`.

**Tests.** `VoteHandlerTest`: a PreVote changes neither term nor vote, also on disk after a restart; it is refused while a leader is active, and uses the same log check. `RaftNodeTest`: a timeout leads to a PreVote before `startElection`; without a majority the term never grows, even after replies with a higher term; a late yes from an earlier round does not count; a follower that heard the leader within 150 ms refuses without resetting its timer; a leader always refuses. Cluster scenarios (50 seeds each, 350 runs in total):

| | Scenario | Checks |
|---|---|---|
| b′ | Crash the leader, wait for a new one, restart the old one with the others' requests to it blocked for 2 s | The new leader stays leader and its term does not change; the restarted node stays a pre-candidate in its old term, then follows |
| c | Partition 1 + 2, then heal | The lone node does not raise its term and does not disrupt the leader; after healing, every node is in the original term under the same leader |
| e | Split vote | Both nodes pass the PreVote at the same instant (fixed 5 ms delays), then split the real vote as before |

**The tests catch the bug.** With the "heard from a leader recently" check removed, scenario b′ fails for all 50 seeds (the restarted node wins term 4 and the new leader of term 3 steps down), scenario c for 11 seeds, and one `RaftNodeTest`. The change was not committed.

### 3.7 Running a real cluster (done)

**Configuration.** `RAFTKV_PEERS` (e.g. `b=raftkv-b:50052,c=raftkv-c:50052`), `RAFTKV_NODE_ID` and `RAFTKV_RAFT_PORT` (default 50052) are parsed by `ClusterConfig`, which rejects malformed entries, duplicate IDs and a node listed as its own peer. Without `RAFTKV_PEERS` the server runs exactly as in milestone 1: no Raft, no `raft-state` file.

**Wiring (`RaftKvServer`).** In a cluster, a node opens `PersistentState` in its data directory (next to the log), creates a `RaftNode` on an `ExecutorScheduler` thread named `raft-{id}`, and serves the `Raft` gRPC service on its own port, separate from the client API. The last log index comes from `DurableKvStore::lastIndex`, which is now `synchronized`: the Raft thread reads it while writes run on gRPC threads. The last log term is 0 until log entries carry a term (milestone 3).

**`RaftService`** (server side) has no logic: it hands each RPC to `RaftNode`, which handles it on the Raft thread, so gRPC threads never touch Raft state. If the node cannot answer (stopped, or a failed persist), the call fails with `UNAVAILABLE`.

**`GrpcRaftTransport`** (client side) keeps one plaintext channel per peer and puts a **100 ms deadline** on every call (below the 150 ms minimum election timeout). A peer that never answers becomes a failed call, which `RaftNode` treats as a lost message. Since then, calls that carry much data get 2 s: snapshot chunks (§7) and `AppendEntries` above 64 KiB (§7.7).

**Reconnecting after a restart.** Docker showed three delays between a peer coming back and the leader reaching it. Each one is now handled:

| Cause | Effect seen | Fix |
|---|---|---|
| The JVM remembers a failed DNS lookup for 10 s; a stopped container's name does not resolve | Leader could not resolve the restarted peer for up to 10 s | DNS caching off (`networkaddress.cache.ttl` and `.negative.ttl` = 0) |
| A connection attempt to a stopped container's address hangs for seconds instead of failing | Restarted node got no heartbeat for ~5 s (it stayed a pre-candidate thanks to PreVote) | Connect timeout of 250 ms per attempt |
| gRPC waits longer and longer between reconnect attempts | Slow recovery after a long outage | `resetConnectBackoff()` after every `UNAVAILABLE` or `DEADLINE_EXCEEDED` |

Before PreVote and these fixes, a leader restarted after 13 s took leadership back in every trial. Now, in three trials of stop leader, wait 13 s, start it again, the restarted node followed the new leader within about 0.2 s, and the new leader kept its term. The time from stopping a leader to a new one is about 0.25 s:

```
19:25:28.454 [shutdown] RaftKvServer - RaftKV stopped                  # leader c stopped
19:25:28.656 [raft-b] node b became PRE_CANDIDATE in term 2
19:25:28.684 [raft-b] node b became CANDIDATE in term 3
19:25:28.717 [raft-b] node b became LEADER in term 3                   # 0.26 s later
19:25:44.464 [main] PersistentState - Loaded Raft state: term 2, votedFor c
19:25:44.598 [raft-c] node c became FOLLOWER in term 2
19:25:44.755 [raft-c] node c became PRE_CANDIDATE in term 2            # no heartbeat yet; term stays
19:25:44.788 [raft-c] node c became FOLLOWER in term 3                 # follows b; no election
```

**Known startup cost.** On a cold start the first RPCs take longer than the 100 ms deadline (connection setup, class loading), so the first few PreVote rounds fail and a leader appears after about 1 s. PreVote keeps those failed rounds from raising the term.

**Logging.** slf4j-simple with timestamps (`HH:mm:ss.SSS`), so election timing can be read from the logs.

## 4. Milestone 3: log replication (done)

Goal: a write acknowledged to a client is stored on a majority and is never lost; every node applies the same commands in the same order; reads return the latest acknowledged data.

### 4.1 Decisions

| Question | Decision | Why |
|---|---|---|
| Existing data | The Raft log is a **new file, `raft-log`**. The milestone-1 log (`raftkv.log`) is ignored with a warning at startup, and never deleted. | Old entries have no term, and in a milestone-2 cluster every node wrote its own, different data, so they cannot be turned into one Raft log. Keeping the file lets a user recover it by hand. |
| Single node (no `RAFTKV_PEERS`) | Runs as a **one-member Raft cluster**. `DurableKvStore` is removed. | One write path instead of two. A single node already elects itself on its own vote (§3.4), and with a majority of one an entry commits as soon as it is fsync'd. |
| Leader hint for clients | A follower answers writes and reads with `FAILED_PRECONDITION` and gRPC metadata **`raftkv-leader-id`** (for example `b`), when it knows the leader. | Nodes know each other only by node-to-node address; the client-facing address differs (in Docker, the host ports). An advertised client address is future work (§4.9). |
| Reads | **ReadIndex** in this milestone (§4.6). | Reading the local map of a node that believes it is leader can return stale data from a deposed leader. |

### 4.2 Log entries gain a term (done)

`LogEntry(index, term, command)`. A new class `RaftLog` replaces the use of `WriteAheadLog`: CRC32-checked, fsync'd records, as in milestone 1, plus a **format version byte** in a file header, `termAt(index)`, `lastIndex`/`lastTerm` and **`truncateFrom(index)`**, which a follower needs to delete a conflicting suffix. A new command type, `NOOP`, has no effect on the state machine (§4.4). The whole log is kept in memory until snapshots (milestone 6). `lastLogTerm` in `RequestVote` becomes the real term of the last entry (wired in step 4).

What `RaftLog` does in detail:

- **File:** a 5-byte header (magic `RLOG`, version `1`), then records `length | crc32 | index term type key value`.
- **Appends** must continue the log: the next index, and a term not lower than the last one. A batch of entries from a leader is written with one fsync.
- **`truncateFrom(index)`** cuts the file at the record's start offset (kept in memory per entry) and forces it to disk before returning. A crash between a truncate and the next append leaves a shorter log, which is safe: the leader sends the missing entries again.
- **Recovery** drops a torn or bad-checksum tail, as in milestone 1. A missing or half-written header means an empty log. Anything that a crash cannot produce (a wrong magic number, for example a milestone-1 log; an unknown version; an index gap; a term going backwards) **refuses to open and leaves the file untouched**, so no data is silently thrown away.
- Step 6 removed `WriteAheadLog` and `DurableKvStore`; `RaftLog` is the only log.

### 4.3 `AppendEntries` (follower side) (done)

**Wire format (done).** `AppendEntriesRequest` gains `prev_log_index`, `prev_log_term`, `entries` and `leader_commit`. An `Entry` carries `term`, a `CommandType` (`PUT`, `DELETE`, `NOOP`; `UNSPECIFIED` is rejected) and key/value, but **no index**: entries sit at `prev_log_index + 1, + 2, ...`, so the index cannot disagree with the position. `AppendEntriesResponse` gains `match_index` (on success: `prev_log_index + entries`, so the leader never has to remember what a request carried, and a late reply cannot lower `matchIndex` because the leader only raises it) and `conflict_index` (on a failed check: where the leader should try next). `EntryCodec` converts between `Entry` and `LogEntry`.

The leader sends `(term, leaderId, prevLogIndex, prevLogTerm, entries[], leaderCommit)`. The rules live in a pure class, `AppendEntriesHandler`, tested one rule at a time like `VoteHandler`:

1. Reject if the follower has no entry at `prevLogIndex` with term `prevLogTerm`. The reply carries a `conflict_index` hint, so the leader can skip back more than one entry per round trip.
2. For each incoming entry: if an entry at the same index has a different term, **delete it and everything after it**, then append. An entry that is already there with the same term is kept. A delayed or repeated request must never delete entries; deletion happens only on a real conflict.
3. The new entries are **fsync'd before the reply**, like the term and the vote.
4. `commitIndex = min(leaderCommit, index of the last new entry)`.

As built (`AppendEntriesHandler`; the term checks stay in `RaftNode`, which wires the handler in step 4):

- **`matchIndex` is `prev_log_index + entries`, not the follower's last index.** Entries after it may be leftovers from a deposed leader that the current leader has not checked yet. They are neither reported as matching nor committed. In the same way, the commit index is `max(old, min(leader_commit, matchIndex))`, so it never goes down.
- **`conflict_index`**: the follower's last index + 1 if its log is too short, otherwise the first index of its term at `prev_log_index`.
- **Malformed requests** are rejected with `conflict_index = 0` and the log untouched: an entry with no type or no term, terms going down, an entry from a term after the leader's, a `prev_log_term` for index 0.
- **A committed entry is never deleted.** If a request would delete one, that can only be a bug elsewhere; the handler throws instead of losing an acknowledged write.
- **Mutation check:** deleting on every overlap (without comparing terms) fails the delayed-request test, and reporting the last index as `matchIndex` fails 2 tests.

### 4.4 Replication and commit (leader side) (done)

- The leader keeps `nextIndex` and `matchIndex` per follower. On a rejection it moves `nextIndex` back (using `conflict_index`) and retries.
- On becoming leader it appends a **`NOOP` entry of its own term**. Entries from earlier terms are committed only through it (next point), and ReadIndex needs it (§4.6).
- An entry is **committed** once it is stored on a majority **and it is from the leader's current term** (Raft paper §5.4.2, Figure 8). Older entries become committed indirectly, as the prefix of a current-term entry.
- Committed entries are applied to the state machine **on the Raft thread**, in order, exactly once.
- `RaftNode.propose(Command)` returns a future that completes when the entry is applied.

As built:

- **`RaftNode` owns the log.** It takes a `RaftLog` and a `StateMachine` (`KvStateMachine` implements it) instead of the milestone-2 `lastLogIndex`/`lastLogTerm` suppliers, and builds its `VoteHandler` and `AppendEntriesHandler` from them. `lastLogTerm` in `RequestVote` is now the real term of the last entry.
- **Sending.** Each follower gets the entries from its `nextIndex` on, at most 64 per request and at most 1 MiB of them (a single larger entry goes alone), with `leaderCommit`. The byte limit keeps a request under gRPC's 4 MiB message limit: a value may be 1 MiB, and a follower that refused every request would never catch up. The leader sends at once after every append (a proposal or its NOOP), after every success that leaves the follower behind, and after every rejection that moves `nextIndex` back; otherwise every 50 ms, which is also the heartbeat. More than one request to the same follower can be in flight. That is harmless, because the follower's rules are idempotent (§4.3).
- **Replies.** A reply counts only if the leader is still leader in the term the request was sent in. `matchIndex` only goes up, so a late reply cannot lower it. `nextIndex` moves back to `conflict_index`, but never below `matchIndex + 1`, and a stale rejection never moves it forward.
- **Commit.** The leader looks for the highest index `n > commitIndex` held by a majority, counting its own log, which is fsync'd before anything is sent. It stops at the first entry from an older term, because terms only go down towards the start of the log, so no older entry is ever counted directly.
- **Commit index after a restart.** It is not stored. A restarted node starts with an empty state machine and re-applies the log from index 1 as it learns the commit index: a leader through its NOOP, a follower through `leader_commit`.
- **Failures.** A proposal to a node that is not the leader fails with `NotLeaderException` (with the leader ID if known; nothing written). A proposal whose leader steps down or stops fails with `OutcomeUnknownException` (§4.5). If writing the log fails, the node stops. An AppendEntries that would delete a committed entry stops the node too, instead of losing an acknowledged write.
- **Server wiring.** The server opens `raft-log` next to the term and vote; since step 6 every client write goes through it (§4.7).
- **Tests.** `RaftNodeReplicationTest` covers: NOOP, majority commit, Figure 8 at the unit level, late and stale replies, catching up from `conflict_index`, batching by count and by size, proposals on a leader, a follower and a single node, step-down and stop, follower apply, rebuilding after a restart, and refusing to delete a committed entry.
  - **Mutation check:** dropping the current-term rule fails the Figure 8 test, and not failing proposals on step-down fails the step-down test.
  - **Test harness:** `junit-platform.properties` now sets a 60 s timeout per test, so a future that a bug never completes fails the test instead of hanging the build. A mutation run did hang this way.

### 4.5 When a leader steps down with writes in flight

The futures of pending writes fail when the leader steps down, but **that does not mean the write failed**: the entry may already be on a majority, and the next leader will then commit it. The client gets `UNAVAILABLE` with the message **"outcome unknown"**, never an error that says the write did not happen. A simulation test covers this: the leader steps down after replicating an entry to a majority but before answering the client, and the entry must exist on the new leader.

### 4.6 Reads (ReadIndex) (done)

1. A leader serves reads only after it has **committed at least one entry from its own term** (its `NOOP`; Raft paper §8). Before that it does not know the full commit index, so `Get` returns `UNAVAILABLE`.
2. It records `readIndex = commitIndex`.
3. It confirms it is still leader: a round of heartbeats acknowledged by a majority.
4. It waits until `lastApplied ≥ readIndex`, then reads the local map.

Lease-based reads are faster but depend on bounded clock drift; they stay a possible later optimization.

As built (step 6, `RaftNode.readIndex()`):

- **Which answers confirm a read.** Every AppendEntries the leader sends gets a sequence number, and per peer the leader keeps the highest number answered in its current term. A read waits for answers to requests sent **after it arrived**: an answer to an older heartbeat may have been sent before a newer leader existed, so it proves nothing. Any answer in the leader's term counts, accepted or rejected: a peer that rejects for a log mismatch still treats the sender as its leader.
- **No extra messages.** A read triggers one immediate round of AppendEntries (the same requests that carry entries and heartbeats); reads arriving together share it.
- **Failures.** On a follower: `NotLeaderException` with the leader hint. Before the NOOP commits: `LeaderNotReadyException`. If the leader steps down while reads wait: `NotLeaderException`. A read changes nothing, so every failure is safe to retry.
- **Single node.** With no peers, the leader is its own majority: it becomes leader as soon as it starts (no election timeout to wait out), and a read is confirmed at once.

### 4.7 Clients (done)

- `Put` and `Delete` go through `propose` and are answered after the entry is applied.
- A follower answers with `FAILED_PRECONDITION` and `raftkv-leader-id` (§4.1).
- A write that does not commit within the client timeout gets `UNAVAILABLE` ("outcome unknown").
- Retrying a write after a timeout can apply it twice. The fix (client IDs with sequence numbers, deduplicated in the state machine) is future work (§4.9).

As built (step 6). `KeyValueService` talks to a small `KvStore` interface (`write`, `read`); `RaftKvStore` implements it with `RaftNode.propose` and `RaftNode.readIndex` plus the `KvStateMachine`. The client timeout is 5 s. Status codes:

| Situation | Status | Retry? |
|---|---|---|
| invalid key or value | `INVALID_ARGUMENT` | no |
| this node is not the leader | `FAILED_PRECONDITION`, trailer `raftkv-leader-id` if the leader is known | yes, at the leader: nothing was written |
| a write's leader stepped down, or the write did not commit within the timeout | `UNAVAILABLE`, "outcome unknown: ..." | with care: the write may still be applied |
| a new leader has not committed its NOOP yet, or a read was not confirmed in time | `UNAVAILABLE` | yes: a read changes nothing |
| the node has stopped (for example after a disk error) | `UNAVAILABLE` | yes, at another node |
| anything unexpected | `INTERNAL`, no details (they go to the server log) | |

- **One code path.** Without `RAFTKV_PEERS` the node is a one-member cluster (node ID `node`, or `RAFTKV_NODE_ID`) and runs no node-to-node service. Index 1 of a new log is the first leader's NOOP, so the first write gets index 2, not 1 as in milestone 1.
- **The milestone-1 log** (`raftkv.log`), if present, is logged as a warning at startup and left untouched.

### 4.8 Steps

Each step is a branch `milestone-3/<step-name>` and a pull request.

| # | Branch | What | Main tests |
|---|---|---|---|
| 1 | `raft-log` | `LogEntry` with term, `RaftLog` (version byte, `truncateFrom`, `termAt`), `NOOP` | restart after truncate; torn record after truncate; crash between truncate and append |
| 2 | `append-entries-proto` | `prev_log_index`, `prev_log_term`, `entries`, `leader_commit`; reply with `conflict_index` | proto round trip |
| 3 | `follower-append` | `AppendEntriesHandler` (§4.3) | one test per rule; a stale or repeated request deletes nothing |
| 4 | `leader-replication` | `nextIndex`/`matchIndex`, `NOOP`, `propose`, commit rule, apply, failing futures on step-down | a lagging follower catches up; commit only on a majority; only current-term entries are counted |
| 5 | `replication-sim` | Client writes in `SimulatedCluster`; after every step check **Log Matching**, **State Machine Safety**, **Leader Completeness** and "an acknowledged write never disappears" | old leader with a divergent suffix rejoins; minority leader cannot commit; Figure 8; step-down after majority replication (§4.5); 50 seeds each; mutation checks |
| 6 | `client-path` | `KeyValueService` through Raft, one-member cluster, leader hint, ReadIndex | a new leader does not serve reads before its `NOOP` commits; write on the leader, read on the next leader |
| 7 | `cluster-run` | Docker check, README, `docs/milestone-3-explained.sr.md` | manual: write, stop the leader, read from the new one; load check (§4.9). **Done:** see below |

**Step 7, manual Docker check** (3 of 3 runs passed, each on a fresh cluster): write `x=1` on the leader; a follower answers `FAILED_PRECONDITION` with `raftkv-leader-id`; stop the leader; the new leader reads `x=1`; write `x=2`; restart the old leader, which then names the new leader; stop the new leader; the leader of the remaining two (in all 3 runs, the old leader) reads `x=2`, a write made while it was down. On this Windows host, Hyper-V had reserved ports 50060–50159, so the check used host ports 55051/55061/55071 through a compose override; the README says how.

### 4.9 Known limits and future work

- **fsync on the Raft thread.** One fsync per write runs on the thread that also sends heartbeats, so under load a heartbeat can be late and start a needless election. Step 7 measured it: 1000 `Put`s in a row from one client against the leader of the Docker cluster (Docker Desktop on Windows), 3 times on a fresh cluster. Result: 0 failures, about 52 writes/s, p50 17.5 ms, p99 37 ms, max 390 ms (the first call); **no new `became CANDIDATE`** (every role change was in the startup election; the term stayed 1). So it is not a problem at this load, but throughput is bounded by one fsync per write on leader and follower in turn; group commit and fsync off the Raft thread stay on the list for milestone 6.
- **Duplicate writes on retry**: client IDs and sequence numbers.
- **Advertised client address**: `RAFTKV_ADVERTISED_ADDRESS`, so the leader hint can carry an address a client can dial, not only a node ID.
- **Whole log in memory**: snapshots and compaction in milestone 6.
- **Membership changes**: out of scope (§1).

### 4.10 Replication simulation tests (done)

`SimulatedCluster` (§3.5) now also takes client writes (`propose`, `write`) and records every write acknowledged to a client. After **every task** it checks, in this order:

1. **Election Safety** and terms that never go down (as in milestone 2).
2. **Log Matching**: two running nodes whose logs share an (index, term) are identical up to that index.
3. **Committed entries never change**: every entry at or below any node's commit index is recorded, and no node may later report a different entry as committed there.
4. **State Machine Safety**: every applied entry is the committed entry at its index.
5. **Acknowledged writes are committed**: every write a client was told succeeded is the committed entry at its index.
6. **Leader Completeness**: a leader holds every entry committed in its term or an earlier one. A deposed leader of an older term that has not heard of the newer one yet is exempt; it cannot commit anything.

`ClusterReplicationTest` runs 7 scenarios × 50 seeds:

| Scenario | What it shows |
|---|---|
| 20 writes | every node applies the same entries in the same order |
| leader steps down after a majority has a write (§4.5) | the client gets "outcome unknown"; the next leader, which must be a node holding the entry, commits it, and every node applies it |
| cut-off leader with a divergent suffix rejoins | its uncommitted entries are deleted and replaced; their clients got "outcome unknown"; logs converge |
| leader in a minority | it stays leader of its old term but commits nothing |
| follower crashes, misses 10 writes, restarts | it catches up and rebuilds its state machine from the log |
| leader crashes with uncommitted writes, restarts | only those writes are lost |
| **Figure 8** on 3 nodes | a returning old leader copies its old-term entries to a majority, but does not commit them; a node with a newer last term then wins and overwrites them, safely |

**How the Figure 8 run is forced.** The returning leader's first batch must hold only old-term entries, so it needs more than 64 of them (`MAX_ENTRIES_PER_REQUEST`); its own NOOP comes later. Once the follower stores that batch, the leader's next requests are blocked but the follower's acknowledgement gets through.

**Mutation checks** (not committed):

| Mutation | Result |
|---|---|
| count replicas of old-term entries (drop the current-term rule) | Figure 8 fails **50/50**: "Leader … lacks committed entry", caught by Leader Completeness |
| follower keeps a conflicting entry instead of deleting the suffix | **150/350** fail; the divergent-suffix scenario fails **50/50** with "Log Matching broken" |
| (step 6) serve reads before the leader's NOOP commits | "read on the next leader" fails **44/50** with "Read not linearizable: read index … below the acknowledged write"; the unit test fails |
| (step 6) answer reads without a confirmation round | "deposed leader" fails **50/50** with "Read not linearizable"; 4 unit tests fail |
| (step 6) count answers to requests sent before the read | only the unit test `answersToRequestsSentBeforeTheReadDoNotConfirmIt` fails: in the simulation, a cut-off leader receives no answers at all, old or new |

The first version of the divergent-suffix scenario had the new leader write exactly as many entries as the old leader's divergent suffix. The no-truncate mutation then broke "committed entries never change" but not Log Matching, because the follower appended nothing after its stale entries. One more write on the new side covers the textbook case (Raft paper, Figure 7): the leader's log is longer than the stale suffix.

**Reads (step 6).** `read(id, key)` goes through ReadIndex like the client API. A 7th invariant, **reads are linearizable**, checks every read that succeeds: its read index is at or above every write acknowledged before the read was sent, and the state machine has applied that index. Two more scenarios (9 × 50 runs in total):

| Scenario | What it shows |
|---|---|
| write, crash the leader, read on the next leader | the read returns the last acknowledged value; before its NOOP commits, the new leader answers "not ready" and the client retries |
| leader cut off, the other side elects a leader and overwrites a key | the old leader, which still believes it leads, never answers the read from its stale map; after the heal the read fails with `NotLeaderException` |

**Simulated network.** Whether a message is delivered is decided when it arrives, so a request sent across a cut link is still delivered if the link is healed within its 1–10 ms delay. Scenarios that need a cut-off node's messages to be lost wait 20 ms before healing.

## 5. Milestone 4: testing under failure (done)

Goal: show that an acknowledged write is never lost and that **every history of client operations is linearizable**, both in the simulation under a hostile network and on a real cluster under real faults (killed, paused and cut-off containers).

### 5.1 Decisions

| Question | Decision | Why |
|---|---|---|
| Network model in the simulation | Keep the request/response (RPC) model of `RaftTransport` and add: **long delays** (a small share of messages, requests and responses alike, take 200–2000 ms, longer than the election timeout), **reordering** (every message gets its own delay), and **duplication** (a request is delivered and handled again later; whichever response arrives first goes to the caller). The 100 ms deadline of `GrpcRaftTransport` is **not** modelled. | Raft must be safe on a fully asynchronous network, so the simulation is deliberately harsher than production. Rewriting the transport as one-way messages would change production code for little gain: gRPC is request/response. |
| The step-6 ReadIndex mutation | "Count answers to requests sent before the read" (§4.10) **must fail in the simulation**, not only in its unit test. Two scenarios target it: (a) a cut-off leader receives a response from its own term only after a new leader has committed a write; (b) 5 nodes partitioned `{L, F2}` vs `{F3, F4, F5}`: L keeps getting fresh answers from F2, and under the mutation its old answers from F3–F5 would complete a majority. | In milestone 3 only the unit test caught it, because a cut-off leader in the simulation received no answers at all. If it still does not fail, work stops and the user decides. |
| Linearizability checking | Our own checker in test code: a Wing–Gong / Knossos-style search with memoization, for a **register per key** (keys are independent, so histories stay small). An operation that ended "outcome unknown" or timed out stays **open**: it may take effect at any point after its call, or never. **Every write attempt writes a unique value**, so checking stays sound without deduplication (§4.9). One checker serves both the simulation and the Docker tests. | Knossos (Clojure) or Porcupine (Go) would add another language and toolchain to the build for little gain. |
| Container-level faults | **Testcontainers** in a separate Maven profile, `./mvnw verify -Pchaos`, and a separate CI job. Faults: `docker kill` + restart, `docker pause`/`unpause` (a frozen leader, like a long GC pause), `docker network disconnect`/`connect` (a partition). Plain `./mvnw verify` stays fast and needs no Docker. | Scripts around Compose are harder to run in CI and to feed into the checker. Out of scope, written down in §5.5: clock jumps (the nodes use a monotonic clock), disk faults, `tc`/`iptables` (they need `NET_ADMIN`). |

### 5.2 Hostile network in the simulation (done)

- **Delays.** Most messages keep the 1–10 ms delay; a seeded share is delayed 200–2000 ms. Since every message draws its own delay, long delays also reorder messages across rounds and terms, not just within one round.
- **Duplicates.** A duplicated request is handled by the receiver a second time, later, exactly as if it had been sent twice. This exercises the idempotence of `AppendEntriesHandler` (§4.3) and the vote rules on repeated `RequestVote`s.
- **Responses arrive late, not never.** A response is lost only if the link is cut, or the sender restarted, as today. A late response from an earlier round or term must be ignored by the rules already in `RaftNode` (round counters, `requestTerm`, `matchIndex` only going up).
- **Profiles.** The existing election and replication scenarios run under both the current network and the hostile one. All invariants (§3.5, §4.10) are still checked after every task.
- **Mutations again.** Every mutation from milestones 2 and 3 is run again under the hostile network and must still be caught; the ReadIndex mutation above must now be caught by the simulation too.

As built (step 1):

- **`SimulatedCluster.Network`**: `CALM` (1–10 ms, as before) and `HOSTILE` (5% of messages 200–2000 ms, 5% of requests delivered twice). On a calm network no extra random numbers are drawn, so every milestone-2 and milestone-3 run replays exactly as before. A duplicate that cannot be delivered, or whose response is lost, just vanishes; only the original reports failures to the caller; the first response to arrive completes the call. `holdResponses(responder, caller)` / `releaseHeldResponses()` force a late response at an exact moment.
- **Every scenario runs on both networks**: `ClusterElectionTest` 7 × 2 × 50 = 700 runs (8 × 2 × 50 = 800 since the follow-up below), `ClusterReplicationTest` 11 × 2 × 50 = 1100 runs. The hostile network found **no violated invariant** in existing code. It broke three scenario set-ups that depend on exact timing, not safety:
  - *split vote* (needs every message to take exactly 5 ms) and *Figure 8* (needs one exact order of events): the set-up runs on a calm network, then the network under test takes over for the rest (the later election rounds; s3 overwriting the old-term entries);
  - *leader crashes with uncommitted writes*: a request sent while the leader was cut off can arrive after the heal, so a "lost" write may reach a follower and be committed. That is correct (its client got "outcome unknown"), so on the hostile network the scenario checks only that every node ends with the same log and state, and that the acknowledged writes are there.
- **New scenarios for the ReadIndex mutation** (§5.1): *late answer from before the read* (3 nodes: the leader's requests are blocked both ways, a follower's heartbeat answer from the old term is held and delivered after the read arrives) and *leader with a minority that still answers* (5 nodes, `{L, F}` vs the other three).

**Mutation checks on both networks** (not committed; each run is the whole test class):

| Mutation | Caught by (calm / hostile, of 50) |
|---|---|
| vote twice in a term (no "already voted" check, and no guard in `PersistentState`) | 182 of 700 fail, "Two leaders in term 1"; split vote 50/50 on both |
| PreVote without the "recently heard a leader" check | partition 1 vs 2: 11 / 10; restarted follower with an up-to-date log (follow-up): **50 / 50** |
| count replicas of old-term entries (no current-term rule) | Figure 8: 50 / 50, "Leader … lacks committed entry" |
| follower keeps a conflicting entry (no truncate) | divergent suffix 50 / 50, Figure 8 50 / 50, leader crash 50 / 49; "Log Matching broken" or "Committed entry … changed" |
| serve reads before the leader's NOOP commits | read on the next leader: 44 / 44 |
| answer reads without a confirmation round | the three stale-read scenarios: 50 / 50 each |
| **count answers to requests sent before the read** (the step-6 mutation) | **5-node minority leader: 50 / 50; late answer: 50 / 48**, "Read not linearizable" |
| count read confirmations per response instead of per distinct peer (follow-up) | 5-node minority leader: **50 / 50** (F2 answers several heartbeats after the read) |
| count votes per response instead of as a set of peers (follow-up) | not catchable: an **equivalent mutant**, see below |

The step-6 mutation is now caught by the simulation, as required. In milestone 2 the PreVote mutation also broke the "restarted old leader" scenario 50/50; since milestone 3 it no longer does, on either network. The restarted old leader now has an older log than the new leader (whose NOOP is of a newer term), so the election restriction refuses its PreVote even without the leader check. The partition scenario, where the lone node's log is as up to date as the others', still catches it.

Follow-up (on the step-2 branch, at the user's request):

- **PreVote as the only protection.** A new scenario, *restarted follower with an up-to-date log*: a follower that holds the leader's whole log crashes, nothing is written while it is down, and after the restart the others' requests to it stay blocked (as in the old-leader scenario). Its last entry equals everyone's, so the log check would grant it a vote; only "I still hear a leader" refuses it. The PreVote mutation fails it **50 / 50 on both networks**; correct code passes all 100 runs.
- **Duplicated responses are not modelled.** In the RPC model a `RaftTransport` call completes one future, and a gRPC unary call has at most one response, so a second response can never reach `RaftNode`. The real-world way to get two grants from one peer is two separate calls in one round (a retry), and `RaftNode` makes none: one RequestVote per peer per term (`becomeCandidate`, the only sender, raises the term first), one PreVote per peer per round (`preVoteRound`), no retry in `send`; the "retry at once" in `GrpcRaftTransport` only resets the connection back-off, and no gRPC retry policy is configured. So counting votes per response instead of as a `Set` of peers is an **equivalent mutant** today. A comment at the vote counting code says to add a test where the same peer grants twice if retries within a round are ever added. Read confirmations are different: a leader sends a peer many AppendEntries, so counting per response instead of per peer is caught (table above).

**Check after milestone 6** (audit; every mutation above and in §5.3 that needs no Docker was run again, not committed). Check-quorum (§7, step 4) makes a leader that no majority answers step down after 300 ms, which hides some of these bugs:

- The two scenarios for the step-6 mutation had weakened without anyone noticing: the old leader had often stepped down before the read arrived, so the read was simply refused. The mutation failed late answer 41 / 32 and 5-node minority leader 44 / 29 (calm / hostile, of 50). Now one follower's old answers arrive very late, one every 100 ms (`trickleHeldResponses`), which satisfies check-quorum, and each run asserts that the old leader still leads when the read is sent. The mutation fails **50 / 50 in both scenarios** again.
- **"Answer reads without a confirmation round" was no longer caught by the random workload**: 0 of 200 seeds (16 before check-quorum). The directed tests still caught it: `ClusterHistoryTest` 86 of 100 client histories, late answer and minority leader 50 / 50 each, deposed leader 48 / 42.
- **The workload was therefore strengthened.** (1) A new random fault replaces a leader that does not notice it: the answers of just enough followers for a majority take 1.5–2.5 s longer (`slowResponses`), then no request passes between the leader and the others any more, while the old answers keep arriving and satisfy check-quorum. (2) One of the four clients only reads. With the fault alone (1–2 s) the old-answers mutation failed only 4 of 200 seeds: a client that writes waits for its timeout on the old leader and moves on, so few were left there to read. Now, over the 200 CI seeds, reads without a confirmation round fail **72**, and counting answers to requests sent before the read, which the workload had never caught, fails **84**. Correct code passes all 200.
- "Get served locally only on a node that believes it is leader" fails `ClusterHistoryTest` 87 of 100 (100 before), and the double mutation of §5.3 98 of 100 (100 before; 100 with the invariants on). The other results still hold: vote twice 194 of 800, PreVote 50 / 50 and 11 / 12, old-term entries 50 / 50, no truncate 50 / 50, 50 / 50 and 50 / 49, reads before the NOOP 44 / 44, confirmations per response 50 / 50, Get served locally on every node 100 of 100, `ChaosClient` 5 tests and 1 test.
- **New invariant: no node stops itself.** A `RaftNode` that finds its state inconsistent stops; to the others it only looked unreachable. With a mutation that stops a follower on a very old request, 4 of 40 workload seeds failed only through this check.
- The checker agreed with an independent brute-force search on 300,000 random histories of 2–7 operations (one-off check, not in the repository).

### 5.3 Client histories and the checker (done)

- **History.** For every client operation: the call time, the completion time, and the outcome (`ok` with the value read or written, `fail` when nothing can have happened, e.g. `FAILED_PRECONDITION`, `INVALID_ARGUMENT`, or `open` for "outcome unknown" and timeouts).
- **Checker.** Per key, it searches for an order of the operations that respects real time (an operation that completed before another was called comes first) and the register semantics (a read returns the last write before it). Open operations may be placed anywhere after their call or left out.
- **In the simulation.** Several concurrent clients follow the leader hint, retry, and time out, while random faults happen: crashes and restarts, partitions, long delays. The history of each run goes to the checker, on top of the per-step invariants.
- **In Docker.** A test client over real gRPC does the same against the containers, recording times with a monotonic clock.

As built (step 2), in test code, package `io.github.ncitakovic.raftkv.history`:

- **`History`** (thread-safe). A client calls `invokeRead/invokeWrite/invokeDelete` *before* sending a request and `ok`, `read(call, value)`, `fail` or `unknown` *after* the response. Every event takes the next number of one sequence, and the checker orders operations by those numbers, not by clock readings: a return recorded before a call really happened before it, on one fake clock or across client threads. An operation never completed (the client gave up, the run ended) is **open**. The history refuses a write value used before, so every write is unique.
- **Outcomes.** `fail` only when the request certainly never reached the Raft log: `FAILED_PRECONDITION` from a follower and `INVALID_ARGUMENT` (input validation). Everything else, every `UNAVAILABLE` included ("not running" or "not ready" cannot be told apart from "outcome unknown" over gRPC), is `unknown`. **"Outcome unknown" and timeouts are `unknown`: open, never failed.** An open write may take effect at any point after its call, or never: it has no return, so it never holds another operation back, and the search may finish without placing it. Treating it as failed would reject correct histories (a read that saw it); treating it as successful would force it to take effect. An open write that no read saw is dropped up front (placing it can only set a value nobody reads); open reads are dropped (they returned nothing).
- **`LinearizabilityChecker`**: per key (linearizability is compositional, so each key is checked alone), a depth-first Wing–Gong search with Lowe/Knossos memoization: the next operation must have been called before every pending return; a read must return the current value; each (operations done, current value) configuration is explored once. On failure it reports the key, the longest valid order it found, and the operations that cannot follow it.
- **Limits** (written here as asked): at most **100 operations per key** to search (failed operations and dropped open ones do not count; more is refused with an exception, so a longer run must use more keys), and at most **5,000,000 configurations per key**; past that the check throws instead of running for hours. A history that was not fully checked is never reported as linearizable.
- **Tests** (33): hand-written linearizable and non-linearizable histories (a stale read after an acknowledged write; values going backwards between sequential reads; a read of a value never written; open writes that take effect, never take effect, take effect long after the client gave up, but not before their call and not twice; a failed write's value read; a violation reported for its own key only); the limits; and the time bound: 5 seeds of 20 keys × 100 operations by 5 clients, with open writes, linearizable by construction, plus the same with one certainly-stale read injected. Each is checked in well under a second (bound in the test: 10 s).
- **First use in the simulation**, `ClusterHistoryTest` (2 × 50 runs): a writer and three readers, one per node, read through the client API's own store (`RaftKvStore`, via `SimulatedCluster.store`); the leader is cut off, the others elect a new one and acknowledge a newer write; reads go to every node again, including the old leader; then the partition heals. Every history is linearizable.

**Mutation checks for the checker** (not committed):

| Mutation in `RaftKvStore.read` | Result |
|---|---|
| Get served locally on any node, without ReadIndex | `ClusterHistoryTest` **100 / 100** fail, "NOT linearizable, key x" (often already a follower that has not applied the first write); also 1 server restart test |
| Get served locally only on a node that believes it is leader (followers still refuse) | `ClusterHistoryTest` **100 / 100** (calm and hostile): the cut-off old leader returns `v0` after `v1` was acknowledged by the new leader |

As built (step 3):

- **`ClusterWorkloadTest`**: 4 concurrent clients, 8 keys, 6 s of simulated time on the hostile network; 3 nodes for even seeds, 5 for odd ones. **200 seeds in CI**; more with `-Dsim.seeds=N` (`-Dsim.firstSeed=S` to start elsewhere). Clients send to the node they believe leads, follow the leader hint of a refusal, give up after 1 s, and pause 10–60 ms between operations; every attempt is its own operation, every write attempt writes a new value. 50% reads, 40% writes, 10% deletes; at most 90 attempts per key, so a key stays under the checker's limit of 100 even with the final read.
- **Nemesis**, every 300–1200 ms: crash a node (at most a minority down), restart one, cut off the current leader, cut off a random minority, or heal (and, since the audit, replace a leader that does not notice it, §5.2). A new partition replaces the previous one: in a first version partitions piled up, and one seed spent 4.5 s with no majority anywhere (safe, but the run checked almost nothing). Then everything heals, every node restarts, and a final read of every key goes through the leader.
- **Outcomes, as the real client will see them**: only `NotLeaderException` (`FAILED_PRECONDITION`) is a certain failure; everything else, every kind of `UNAVAILABLE` and every timeout, leaves the operation open. The step-2 scenario was changed to the same rule (it had counted "node not running" as failed).
- **History statistics.** Every run counts its clients' operations (final reads excluded): ok / certainly failed / open, for reads and writes (deletes included) separately. A run with fewer than **50 successful operations** fails with "vacuous history". At the end the test prints the totals, the spread and the worst seed. Over the 200 CI seeds (measured in milestone 4; since the audit, §5.2: min 111, median 384, max 521):

  | | ok | certainly failed | open |
  |---|---|---|---|
  | reads | 31,581 | 5,624 | 636 |
  | writes | 31,243 | 5,221 | 901 |

  Successful operations per run: **min 73, median 317, max 535**; the worst run is seed 56 (5 nodes): 44 reads and 29 writes succeeded, about 300 attempts were refused while the leader moved. N = 50 leaves room below the worst seed. The per-step invariants stay on. `-Dsim.invariants=off` turns them off, **only for mutation checks by hand**, to show what the client history alone reveals.
- **Cost**: about 1.9 s per run on a Windows laptop (≈ 6 min for 200 seeds; almost all of it the simulation and its fsyncs, the checker takes milliseconds); CI on Linux is about 5 × faster.
- **Figure 8 with a client history**, a second scenario next to the original (PR #21 had changed the original in place; it was restored in the next step and is unchanged: 70 entries, no restart of s2; M2 still fails it 50 / 50 per network through the invariants, "Leader … lacks committed entry"). The new one records a history: s1's old writes (open, it crashed), reads of `old5` on s1 in step 3, and a final read after s3 took over. It needed two changes to be able to show anything: s1 has 250 old entries instead of 70 (a read needs a confirmation round, and that request carries the next batch; with 70 the second batch already held s1's NOOP, which made the commit legitimate), and s2 restarts in step 4 (see the third protection below).

**Mutation checks for step 3** (not committed; `-Dsim.invariants=off` unless noted):

| Mutation | Result |
|---|---|
| M1: answer reads without a confirmation round | workload: **16 / 200** histories not linearizable. In all 16 the stale read happened while a leader was cut off: 10 under "isolate leader", 6 under a one-node partition that had cut off the leader; 0.2–3.3 s after the cut. It takes a client that still sends reads to the old leader (it believes it leads and answers at once) after the majority acknowledged a newer write to the same key |
| M2: count replicas of old-term entries (no current-term rule) | workload: 0 / 200, and 0 / 200 with the invariants on too: the unsafe state never arises there. Figure 8 history: 0 / 100. **Caught by the invariants only** (Figure 8: 50 / 50 per network) |
| reads before the leader's own NOOP commits (no wait at `RaftNode.java:241`) alone | Figure 8 history: 0 / 100 (s1's commit index is still 1, so it reads absent: stale is impossible) |
| **M2 + no NOOP wait** (double mutation) | Figure 8: **100 / 100 rejected by the checker**: `write old5 = x5` open, s1 reads `x5`, the final read after s3 took over returns absent. With the invariants on: 100 / 100 "Leader … lacks committed entry" |

**M2 is masked for clients by defense in depth.** Alone it cannot produce a non-linearizable client history, because two other rules shield clients:

1. *Earlier-term writes are "outcome unknown".* An entry committed by counting is from an earlier term, so the leader that proposed it has stepped down or restarted, and its client was told "outcome unknown" (`becomeFollower` → `failPending`, `RaftNode.java:448` and `:713-717`): the write is open, so no acknowledged write can be lost this way.
2. *Reads wait for the leader's own NOOP.* ReadIndex refuses reads until an entry of the leader's term is committed (`RaftNode.java:241`). Once the NOOP is on a majority, every entry before it really is committed, so the wrongly committed entries are never visible to a read before they become safe.

A third protection holds while a node stays up: a follower refuses an AppendEntries that would delete an entry it knows is committed and stops (`AppendEntriesHandler.java:90`, `RaftNode.java:356-360`). Its commit index is volatile, so it is gone after a restart; the Figure 8 scenario restarts s2 so that the double mutation can be seen at all.

Not done: the burst mode considered for M2 (more than 64 proposals to a cut-off leader, to reach Figure 8 in random runs). M2 cannot show in a client history on its own anyway, so it would only add CI time.

As built (step 4), `ChaosClient` in test code (package `io.github.ncitakovic.raftkv.chaos`), for the Docker tests of step 5:

- **One client = one logical process** over the real gRPC API (blocking stubs), one operation at a time; several clients on several threads share one `History`. `ChaosClient.monotonicHistory()` gives a history whose report times are milliseconds on `System.nanoTime` (wall-clock time can jump); the checker orders by the history's event sequence anyway.
- **Where it sends**: to the node it believes leads. `FAILED_PRECONDITION` → the node named in the `raftkv-leader-id` trailer (a name it does not know is ignored), otherwise the next node in order; after any other error it also moves to the next node (the one it used may be down, paused or cut off).
- **What it records**, one operation per attempt: certainly failed only for `FAILED_PRECONDITION` and `INVALID_ARGUMENT`; open for everything else (`UNAVAILABLE` of every kind, `DEADLINE_EXCEEDED`, `INTERNAL`, a lost connection).
- **Retries**: a refused attempt is retried at once at the next node, as a new operation (a write gets a new value, `<client>-<n>`); a read with an unknown outcome is retried after a pause; a write with an unknown outcome is not retried, the result says `UNKNOWN` and the caller moves on. At most a set number of attempts per operation. Each attempt has its own gRPC deadline, shorter than the server's 5 s, so the client gives up first.
- **No `Thread.sleep` in the client**: the pause before a retried read goes through an injected `LongConsumer`; the unit tests record it instead of waiting. The Docker test (step 5) passes a real pause, since it runs against real time.
- **Tests** (13): three in-process gRPC servers running the real `KeyValueService` over a scripted store per node (leader, follower with or without a hint, "outcome unknown", not ready, silent, down): writes and reads at the leader, absent keys, following the hint, no hint, an unknown hint, an open write that is not retried, a not-ready read retried after a pause, a missed deadline, a node that is down, invalid input, giving up after the attempt limit, delete, and 4 concurrent clients whose shared history the checker finds linearizable.
- **Mutation checks** (not committed): recording `UNAVAILABLE` as a certain failure fails 4 tests; ignoring the leader hint fails "follows the leader hint".

As built (step 5), `DockerChaosIT` with `DockerCluster` (Testcontainers), run by `./mvnw verify -Pchaos` (failsafe, after `package`; plain `./mvnw verify` compiles it but does not run it):

- **Cluster.** 3 containers built from `target/raftkv.jar` on a plain JRE image (a test run does not rebuild the project inside Docker; CI still builds the production `Dockerfile` separately). Each container is on two networks: the default bridge, where its client port is published on a fixed host port (picked free at start, so a killed and restarted container keeps it), and a separate, **internal** Raft network shared by the three nodes, under the alias its peers use (`raftkv-a`, ...); taking a node off that network cuts it off from its peers only (why internal: step 6 below).
- **Faults**, one per round, each against the leader or against a random node: `docker kill` + start (same container, same data), `docker pause` / `unpause`, and taking the node off the Raft network / putting it back (cut off from its peers, still reachable by clients). 6 rounds, about 100 s.
- **A round:** 4 clients that follow the leader write and read 24 fresh keys (half reads, half puts; no deletes, so that a key read as absent at the end means no write to it was acknowledged); **one pinned reader per node** reads only from that node, whatever it answers; after 3 s the fault, for 5 s; heal; 5 s more; then a final read of every key through the leader.
- **Checked every round:** the history is linearizable; every acknowledged write is still readable (the final value of its key is that write or one that may have come after it; with no deletes, "absent" is allowed only for keys with no acknowledged write); at least 20 acknowledged writes; and once the cluster is quiet, the three `raft-log` files (copied out of the containers and read with `RaftLog`) are identical.
- **Real time.** This is the one test that waits in real time (it measures a real cluster, whose clock cannot be injected); every wait goes through `DockerChaosIT.pause`. The unit and simulation tests keep the no-`Thread.sleep` rule.

**Two lessons from building it:**

1. *The test first missed the bug it exists for.* A store that serves reads locally on a node that believes it leads (followers still refuse) passed all 6 rounds. A probe showed the cut-off leader does answer such reads; but the clients had all moved away from it: each one's first request after the fault timed out (some during the Docker call itself) and it went on to another node, which sent it to the new leader. A client that keeps reading from the old leader is what reveals it, so the test now has one pinned reader per node (like an application that talks only to its local replica). With correct code, the pinned reader of a cut-off leader only times out (open: harmless).
2. *Measuring from the end of the Docker call is wrong.* On Docker Desktop `docker kill` takes 0.6–0.7 s to return, and by then the followers of a killed leader are already electing a new one: "first write after the fault" came out at 40–90 ms, faster than an election timeout. The report now gives the stretch without an acknowledged write from the last one before the call to the first one after it, with the call's own duration next to it.

**Mutation checks** (not committed; the mutated jar runs in the containers):

| Mutation in `RaftKvStore.read` | Result |
|---|---|
| Get served locally on every node | 1 of 6 rounds fails, "NOT linearizable" (a lagging follower, already before the fault) |
| Get served locally only on a node that believes it leads | before the pinned readers: **0 of 6**; with them: **3 of 6** fail, "NOT linearizable": cut off from the Raft network (twice: leader target, and the random node was the leader), and **paused leader**: after `unpause` it still believes it leads and, with the mutation, answers reads before it learns of the newer term |

**Stability and measurements** (Windows laptop, Docker Desktop 28; 3 runs in a row with the final test, all 18 rounds green; 4 earlier runs of the previous version green too):

| Fault | No acknowledged write across the fault | Docker call | Longest stretch in the round |
|---|---|---|---|
| kill the leader | 0.71–0.81 s | 0.69–0.73 s | 0.44–0.51 s |
| pause the leader | 2.11–2.15 s | ≈ 0.04 s | 2.10–2.15 s |
| cut the leader off | 2.20–2.35 s | 0.27–0.39 s | 2.08–2.16 s |
| fault on a follower | 0.07–0.31 s (mostly the Docker call) | | 0.11–0.13 s |

Reading them: after a **kill**, the clients' connections to the dead node fail at once, so the unavailability is the election itself plus a hop to the new leader, about **0.5 s** (election timeout 150–300 ms, PreVote and vote round trips, the NOOP). A **paused or cut-off** leader does not fail connections: the clients wait for their 2 s deadline before they move on, so the window seen by clients is **≈ 2.1 s** and is set by the client deadline, not by Raft (the election itself completes in well under 1 s, as after a kill). A shorter client deadline would shorten it, at the price of more "outcome unknown" writes. A fault on a follower costs nothing visible.

### 5.4 Steps

Each step is a branch `milestone-4/<step-name>` and a pull request.

| # | Branch | What | Main tests and checks |
|---|---|---|---|
| 1 | `sim-network` | Long delays, reordering, duplication in `SimulatedCluster`; the hostile profile for the existing scenarios; the 5-node and late-response scenarios (§5.1) | all invariants after every step; **every earlier mutation again; the ReadIndex mutation must fail in the simulation**; every bug found is fixed separately |
| 2 | `linearizability-checker` (done) | History model (call, completion, open) and the checker | hand-written histories: known linearizable and non-linearizable cases; non-linearizable ones must be rejected; a time bound on large histories |
| 3 | `sim-histories` (done) | Concurrent clients with retries and timeouts in the simulation, random faults; each run's history goes to the checker | e.g. 200 seeds in CI, more by hand (`-Dsim.seeds=…`); mutations: reads without confirmation and dropping the current-term rule must yield non-linearizable histories |
| 4 | `chaos-client` (done) | Test client over real gRPC: follows `raftkv-leader-id`, retries, records the history | unit tests against an in-process server |
| 5 | `docker-chaos` (done) | Testcontainers, 3 nodes, a nemesis (kill, pause or disconnect the leader or a random minority), concurrent clients | every round: the history is linearizable, every acknowledged write is readable at the end, logs agree; **measured:** time from losing the leader to the first successful write, and the window without service |
| 6 | `failure-run` (done) | CI job for the chaos profile, README, DESIGN, `docs/milestone-4-explained.sr.md` | the chaos suite N times in a row without a failure |

As built (step 6):

- **CI job `chaos`** (`.github/workflows/ci.yml`), next to `build`: `./mvnw -B verify -Pchaos` with the unit tests skipped (they run in `build`). It runs once on every push and pull request; a manual run (`workflow_dispatch`) takes `runs`, how many times in a row, and stops at the first failure. The failsafe reports of a failed run are kept as the artifact `chaos-reports`.
- **Testcontainers 1.21.3 → 1.21.4.** The first CI run could not reach Docker: 1.21.3 asks for API version 1.32, and the runner's Docker Engine 29 accepts 1.40 and newer.
- **A third lesson: the cut was sometimes a full isolation.** On CI a cut-off leader cost only 0.3 s of writes, against 2.1 s locally. There is no check-quorum, so a cut-off leader does not step down; the clients must have been failing fast. Two checks were added to every round, and the second one found the cause:
  1. *A fault on the leader took effect*: before healing, a different node must lead.
  2. *A node cut off from its peers still answers clients*: the gRPC health check, which involves no Raft. It failed in some local runs (both DISCONNECT rounds of a run together): `DEADLINE_EXCEEDED` on a `READY` connection.

  The cause: Docker (28 locally, 29 on CI) chooses a container's default gateway among its networks partly by how their names sort, and publishes the client port through that network. Testcontainers names the Raft network with a random UUID; when it sorted before `bridge`, the client port went through the Raft network, so a cut-off node lost its clients too. A manual check confirmed it (a network named `0…` takes the default route and the connection drops on disconnect; `z…` does not). The Raft network is now **internal**, which never provides a gateway, whatever its name. With an internal network the health check passed in every run below.

  So the step-5 runs and the first local series of this step were partly weaker than intended: in some runs the DISCONNECT rounds isolated the node from everyone, a test of a crash-like fault rather than of a stale leader that clients can still reach. The mutation checks and the series below were repeated with the fix.
- **N runs in a row, no failure.** N = 10, on both machines:
  - locally (Windows laptop, Docker Desktop 28), with the internal Raft network and both new checks: **10 / 10 runs, 60 / 60 rounds**, 102–105 s each (a first series, before the fix, had also passed 10 / 10);
  - on CI (GitHub `ubuntu-latest`, Docker Engine 29), a manual run with `runs = 10` on the step-6 branch: **10 / 10 runs, 60 / 60 rounds**, about 92 s each, 17.5 min for the job.
- **Mutation checks again** with the final test: Get served locally only on a node that believes it leads fails **2 of 6** rounds, "NOT linearizable" (the paused leader and the cut-off leader; in that run the random-node rounds hit followers).
- **Measurements over the 10 local runs** (60 rounds; "the leader" includes random-node rounds that hit the leader):

  | Fault | Rounds | No acknowledged write across the fault | Docker call | Longest stretch in the round |
  |---|---|---|---|---|
  | kill the leader | 11 | 0.56–1.05 s (median 0.65) | 0.49–0.64 s | 0.33–1.05 s |
  | pause the leader | 15 | 2.07–2.22 s (median 2.12) | 0.02–0.04 s | 2.07–2.22 s |
  | cut the leader off | 14 | 2.07–2.23 s (median 2.10) | 0.12–0.17 s | 2.07–2.23 s |
  | kill a follower | 9 | 0.44–0.66 s, all of it the Docker call | 0.42–0.60 s | 0.11–0.15 s |
  | pause a follower | 5 | 0.05–0.13 s | 0.03–0.05 s | 0.10–0.14 s |
  | cut a follower off | 6 | 0.14–0.24 s, mostly the Docker call | 0.13–0.18 s | 0.10–0.12 s |

  On CI (the same 10-run job) the Docker calls are faster (0.01–0.17 s) and so is a killed leader: 0.21–0.62 s without an acknowledged write (median 0.32); a paused or cut-off leader 2.04–2.15 s; a fault on a follower 0.03–0.25 s.

  So: a killed leader costs **0.2–1.1 s** of writes (election plus a hop to the new leader); a paused or cut-off leader **about 2.1 s**, which is the client's 2 s deadline; a fault on a follower costs nothing visible (the longest stretch stays at the 0.1 s of normal operation).
- **The milestone in Serbian**: `docs/milestone-4-explained.sr.md` (what it does, a code map, three flows step by step, the key rules with file:line, what the tests prove and do not prove, limits, interview questions, what to check yourself). Its hand-run mutation (count read answers to requests sent before the read, `RaftNode.java:263` `> 0`) was re-checked: the 5-node minority-leader scenario fails 100 / 100.

**Stop and ask** (on top of the milestone-3 rules): the ReadIndex mutation does not fail in the simulation; the hostile network finds a violated invariant in existing code (the cause and a proposed fix come first, before the rules in `RaftNode` or the handlers change; obvious small slips excepted); the checker calls a history from the real cluster non-linearizable; a Docker chaos test is flaky; anything changes what clients see.

### 5.5 Known limits and risks

- **CI time.** The replication simulation already takes about 1.5 min; the hostile profile and histories add more. CI runs a fixed number of seeds; longer runs are by hand.
- **Duplication may expose a handler that is not idempotent.** That is what it is for; see the stop rule.
- **The leader hint is only a node ID**, so the test clients need a map from ID to address. `RAFTKV_ADVERTISED_ADDRESS` stays future work (§4.9).
- **Not covered:** clock jumps, disk faults (torn writes on a real file system, full disk, fsync lying), packet-level faults that need `NET_ADMIN`, more than 5 nodes.
- **A missing fsync is not caught.** A simulated crash and `docker kill` both end the process, not the machine: bytes that were written but not fsync'd survive. The order "fsync, then answer" rests on code review and on the count of append fsyncs in `RaftNodeGroupCommitTest`.

## 6. Milestone 5: Kubernetes (done)

Goal: run the 3-node cluster on Kubernetes as a StatefulSet, keep every guarantee of milestone 4 there (no acknowledged write lost, linearizable histories), and show it under the faults Kubernetes itself causes: deleted pods, rolling updates, node drains, all pods restarted at once.

### 6.1 Decisions

| Question | Decision | Why |
|---|---|---|
| Node identity and peers | A **StatefulSet** with 3 replicas and a **headless Service** `raftkv-peers` (`publishNotReadyAddresses: true`). The node ID is the pod name (`raftkv-0`, from the downward API); the peers are the stable DNS names `raftkv-N.raftkv-peers:50052`. **`RAFTKV_PEERS` may list every member, this node included; its own entry is ignored** (today it is refused). | A StatefulSet has one pod template, so every pod gets the same environment. Peers must be resolvable before any pod is ready, or no first leader could be elected. |
| How clients find the leader | **Unchanged API**: a follower still answers `FAILED_PRECONDITION` with the leader's **ID** in `raftkv-leader-id`. On Kubernetes an ID maps to an address by convention: `<id>.raftkv-peers.<namespace>.svc:50051`. A client Service `raftkv` (ClusterIP) is the entry point; whichever pod it reaches either serves or names the leader. | No client-visible change. StatefulSet names are stable, so the convention is reliable; `RAFTKV_ADVERTISED_ADDRESS` stays future work (§4.9). |
| Liveness and readiness | Two gRPC health services, probed by Kubernetes' built-in gRPC probes. **Liveness** = the existing `""` service: the process is up. **Readiness** = a new service **`raftkv-quorum`**: `SERVING` only while the node is the leader or knows the leader of its current term; it is updated from the node's status changes, not by polling. A **startup probe** gives log replay time before liveness counts. | Readiness decides when a rolling update moves to the next pod and what the PodDisruptionBudget counts as healthy. "Process up" would let a rolling update restart the next pod before the previous one has rejoined Raft. Liveness must not depend on Raft, or a partition would make Kubernetes restart healthy pods. |
| Voluntary disruptions | **PodDisruptionBudget** `maxUnavailable: 1`; `podManagementPolicy: Parallel` (all pods start together; ordered start would deadlock: pod 1 would wait for pod 0 to be ready, which needs a quorum); rolling updates still go one pod at a time and wait for readiness. | A drain or rolling update must never take down a majority. |
| Shutdown | On `SIGTERM` the node stops as today (health `NOT_SERVING` first, then the servers, then Raft). **No leadership transfer**: when the leader pod stops, the others elect a new leader after an election timeout. The unavailability this causes during a rolling update is **measured**. | Leadership transfer (`TimeoutNow`) is a new Raft rule with its own tests and mutations; it is future work (§6.4). |
| Storage | One **PersistentVolumeClaim** per pod (`volumeClaimTemplates`), mounted at the data directory; it holds the Raft log and the term and vote. | A pod rescheduled or recreated keeps its log and vote: the durability rule only holds if the disk outlives the pod. |
| Hardening | Non-root (already in the image), `runAsNonRoot`, `readOnlyRootFilesystem` (an `emptyDir` for `/tmp`), all capabilities dropped, `allowPrivilegeEscalation: false`, seccomp `RuntimeDefault`, `fsGroup` for the volume, CPU and memory requests and limits (the JVM sizes its heap from the limit). | Standard for a stateful service; nothing in RaftKV needs more. |
| Manifests | Plain YAML with **kustomize** (`kubectl apply -k deploy/k8s`), no Helm. | Built into `kubectl`; no extra tool to install or template language to learn. |
| Where it is tested | **kind** (Kubernetes in Docker: 1 control plane + 3 workers), locally and in a separate CI job. A Java integration test (`KubernetesIT`, Maven profile `k8s`) reuses `ChaosClient` and `LinearizabilityChecker`, reaching each pod through `kubectl port-forward`. | Real Kubernetes behaviour (scheduler, StatefulSet controller, PDB, probes) without a cloud account; the same checker as milestone 4, so the results are comparable. |

### 6.2 What the Kubernetes test does

- **Set-up** (a script, also used by CI): create the kind cluster, build the image and load it into kind, `kubectl apply -k`, wait until all 3 pods are ready.
- **Clients**: as in `DockerChaosIT` (clients that follow the leader, one pinned reader per pod, unique write values, open operations for unknown outcomes), with the ID → address map pointing at the port-forwards. A port-forward dies with its pod; the test restarts it when the pod is back.
- **Rounds** (each on fresh keys):
  1. delete the leader pod (`kubectl delete pod`), and a random pod;
  2. rolling restart (`kubectl rollout restart`): every pod replaced, one at a time;
  3. drain the node of the leader pod (`kubectl drain`, which respects the PDB), then uncordon. On kind the volumes are node-local, so the pod waits for its node to come back; that is what local disks do in production too;
  4. delete all pods at once: data and vote must come back from the volumes.
- **Checked every round**: the history is linearizable; every acknowledged write is readable at the end; at least 20 acknowledged writes; the logs of the three pods are identical once quiet (copied with `kubectl cp`); the fault took effect (a deleted or drained leader is replaced). After round 4 additionally: every write acknowledged in earlier rounds is still there.
- **Measured**: how long no write was acknowledged across each fault, and over a whole rolling restart.

### 6.3 Steps

Each step is a branch `milestone-5/<step-name>` and a pull request.

| # | Branch | What | Main tests and checks |
|---|---|---|---|
| 1 | `k8s-config` (done) | `RAFTKV_PEERS` may include this node; the readiness health service `raftkv-quorum`, driven by the node's status | unit tests: own entry ignored, other invalid lists still refused; readiness follows becoming leader, learning the leader, losing it, stopping; the server end to end (health over real gRPC); **mutation: readiness that ignores the leader's term must fail a test** |
| 2 | `k8s-manifests` (done) | `deploy/k8s/` (StatefulSet, the two Services, PDB, hardening), the kind config, the set-up script | `kubectl kustomize` renders in CI; by hand on kind: all pods ready, a write through the leader, the leader pod deleted, the write read on the new leader, all pods restarted and the write still there |
| 3 | `k8s-e2e` (done) | `KubernetesIT` (profile `k8s`): the rounds of §6.2 | every round checked as in §6.2; **mutation: Get served locally on a node that believes it leads must make a round fail** (as in milestone 4) |
| 4 | `k8s-run` (done) | CI job for kind, README ("Run on Kubernetes"), DESIGN, `docs/milestone-5-explained.sr.md`, CV bullet | the Kubernetes suite N times in a row without a failure, locally and on CI |

As built (step 1):

- **`ClusterConfig.fromEnv`**: `RAFTKV_PEERS` may list this node; its entry is validated like the others, then left out. A list with only this node gives a one-member cluster. The `ClusterConfig` constructor still refuses this node among its peers (a programming error there).
- **`StatusListener`** (package `raft`): `RaftNode.setStatusListener` is told on the Raft thread about every **change** of the published `RaftStatus` (role, term, known leader; an unchanged status is not reported again) and, once, when the node **stops**, by `stop()` or by fail-stop. No polling.
- **`HealthReporter`** (package `server`) turns that into the two health services:
  - `""` (liveness): `NOT_SERVING` until the servers listen, then `SERVING`; **`NOT_SERVING` again if the node stops** while the process lives on, i.e. after a fail-stop (an unwritable disk or an inconsistent log). Without this, Kubernetes would keep a pod that can no longer take part in Raft. This is a small addition to the plan, which said only "the process is up"; a partitioned node still stays live. A stop is final: a node that fails while it starts (e.g. an unreadable snapshot) may stop on the Raft thread before the main thread reports the servers as listening, and must not turn `SERVING` then (found in a later audit: it did, and Kubernetes would have kept the dead pod).
  - `raftkv-quorum` (readiness): `SERVING` exactly when the status names a leader (`leaderId` present), which `RaftNode` only keeps for the current term: the node is the leader, or a follower that has heard the leader of its term. Not ready while starting, campaigning, or after moving to a newer term whose leader it has not heard yet.
- **Tests** (+15):
  - `ClusterConfigTest` +3: own entry left out, only-this-node, constructor still strict; invalid own entries and a duplicate own entry are still refused;
  - `RaftNodeTest` +5: the listener sees an election step by step, a follower learning and losing the leader in a newer term (no repeat for an unchanged heartbeat), a leader stepping down, one stop, a stop after an error;
  - `HealthReporterTest` (5, over in-process gRPC): before start, alive but not ready, readiness through elections and terms (liveness unaffected), stopped;
  - `RaftKvServerTest` +2, over real gRPC on localhost: a single node is alive and ready once it leads; a cluster member whose peers cannot be reached is alive but not ready.
- **Mutation checks** (not committed):

  | Mutation | Result |
  |---|---|
  | readiness ignores whether the leader of the current term is known (ready unless campaigning) | 3 tests fail (`HealthReporterTest`) |
  | the listener is not told when the node stops | 2 tests fail (`RaftNodeTest`) |
  | liveness stays `SERVING` after a stop | 1 test fails |
  | every publish reported, changed or not | 3 tests fail |

As built (step 2):

- **`deploy/k8s/`** (kustomize, namespace `raftkv`):
  - `statefulset.yaml`: 3 replicas, `podManagementPolicy: Parallel`, rolling updates one pod at a time. The node ID is the pod name (downward API); every pod gets the same `RAFTKV_PEERS` (`raftkv-N=raftkv-N.raftkv-peers:50052`). One 1 Gi PVC per pod at `/var/lib/raftkv`.
  - Probes, all over gRPC on port 50051: startup (`""`, every 2 s, up to 2 min), liveness (`""`, every 10 s, 3 failures), readiness (`raftkv-quorum`, every 2 s, 2 failures).
  - Resources: requests 100m CPU and 384 Mi, limits 1 CPU and 384 Mi (the JVM takes 75 % for its heap). Measured: about 70–120 MB per pod.
  - Hardening: non-root (UID 10001), read-only root file system (an `emptyDir` for `/tmp`), all capabilities dropped, no privilege escalation, seccomp `RuntimeDefault`, `fsGroup`, no service-account token, no service links.
  - **Required pod anti-affinity** on the node name: one Raft member per Kubernetes node, so losing a node costs one member. This goes beyond the plan; it is also what makes the drain round of step 3 meaningful.
  - `namespace.yaml`: the namespace **enforces the "restricted" Pod Security Standard**, so the API server itself refuses a pod that loses the hardening. Also beyond the plan.
  - `services.yaml`: `raftkv-peers` (headless, `publishNotReadyAddresses`, ports 50052 and 50051) and `raftkv` (ClusterIP, client port 50051). `pdb.yaml`: `maxUnavailable: 1`.
- **`Dockerfile`**: the `raftkv` user now has a fixed UID and GID (10001), and `USER` is numeric, so Kubernetes can check `runAsNonRoot`.
- **`deploy/kind/`**: `kind-config.yaml` (1 control plane, 3 workers) and `up.sh`. The script creates the cluster if needed, builds and loads the image, applies the manifests and waits for the rollout; `RESTART=1` also restarts the pods after a rebuild.
- **CI**: the `build` job renders the manifests with `kubectl kustomize`.

**Found on kind and fixed: a restarted peer was not reached for 13 s to several minutes.** On Kubernetes a recreated pod comes back under the same name with a new IP address, and while the old pod shuts down the name briefly does not resolve at all.

- The first manual checks passed, but a restarted pod heard the leader only after 13–27 s.
- During a rolling restart it was much worse: one pod waited 7 minutes and another 100 s, and the rollout stopped (the next pod is replaced only once the previous one is ready).
- The node's own DNS lookups returned the new address within about 3 s, and TCP to it worked.

**What gRPC's own trace showed** (`io.grpc.ChannelLogger` at `FINEST`, with the failure cause added to the debug log for the experiment; neither is committed):

1. When the name stopped resolving, `pick_first` dropped its subchannel. A new subchannel for the new address was created and was `READY` within about 4 s.
2. The subchannel for the **old address** kept trying to connect. It was revived by the `resetConnectBackoff` after every failed call.
3. Each of its failures put the channel back into `TRANSIENT_FAILURE`, so every call failed at once with the old address's error (`connection timed out after 250 ms: …/<old IP>`), for minutes.

In addition, gRPC's DNS resolver does not look a name up again within 30 s: it reads the **system** property `networkaddress.cache.ttl`, not the security property that `RaftKvServer` sets. That explains the 13–27 s.

Setting that system property to 0 was tried first and made things worse: a lookup on every failed heartbeat means more resolution errors, which trigger step 1 above.

**The fix** (`GrpcRaftTransport`) depends on nothing inside gRPC. Per peer, it remembers since when calls have been failing (`UNAVAILABLE` or `DEADLINE_EXCEEDED`; any answer resets it). A call to a peer that has failed for at least `RECONNECT_AFTER` = 1 s first closes the channel and opens a new one, which looks the name up afresh and has no state left from the old address. Channels come from a factory and time from an injected clock, so the tests are deterministic. `resetConnectBackoff` stays for the first second, as in milestone 4.

**Tests** (+4, in `GrpcRaftTransportTest`; the existing tests now pass channel factories):

- a channel stuck on an address nobody listens on is kept at 999 ms and replaced at 1000 ms; the replaced channel is closed, and a peer that answers keeps its channel;
- an answer restarts the countdown;
- other errors (the peer is up and answers with an error) never replace the channel;
- `reconnectAfter` must be positive.

**Mutation checks** (not committed):

| Mutation | Result |
|---|---|
| the channel is never replaced | 2 tests fail |
| replaced after the first failure (no waiting) | 2 tests fail |
| an answer does not reset the countdown | 2 tests fail |
| every failure restarts the countdown (a peer failing every heartbeat would never be reconnected) | 2 tests fail |
| any error counts as a failure | 1 test fails |

**Manual checks on kind** (`up.sh`, then by hand with `grpcurl` and `kubectl`):

- All 3 pods ready, each on its own worker. Followers answer `FAILED_PRECONDITION` with `raftkv-leader-id: raftkv-N`.
- A write through the leader. After the leader pod was deleted, the new leader served it, and the restarted pod loaded its term and vote from the volume. All pods deleted at once: a new leader in a higher term, and both writes still there.

  | | Before the fix | After the fix |
  |---|---|---|
  | Restarted pod hears the leader | 13–27 s; minutes during rolling restarts | 0.01–0.36 s (5 follower and 3 leader deletions) |
  | `kubectl rollout restart`, all 3 pods | 65 s, or stuck | 13 s and 17 s |

- No readiness failure while the cluster was idle (90 s watched).
- Readiness is `NOT_SERVING` for about 1–2 s after a pod starts, until it hears the leader. That is expected and is what holds a rolling update back.

**Resources**: on Docker Desktop with about 2.8 GB, the 4 kind nodes use about 1.6 GB including the 3 pods. Other containers had to be stopped for the cluster to fit.

As built (step 3):

- **`KubernetesIT`** (package `chaos`, Maven profile `k8s`) runs against a cluster that already runs `deploy/k8s` (`up.sh`; since milestone 6 with `SNAPSHOT_THRESHOLD=50`, because every round must take a snapshot); `-Dk8s.context` picks the kube context (default `kind-raftkv`). Five rounds, in this order, each on fresh keys:

  | Round | Fault | Took effect when |
  |---|---|---|
  | `DELETE_LEADER` | `kubectl delete pod` of the leader | another pod leads; the pod comes back as a new pod (new UID) |
  | `DELETE_RANDOM_POD` | the same for a random pod (seeded) | the pod is new; if it led, another pod leads |
  | `ROLLING_RESTART` | `kubectl rollout restart`, then `rollout status` | all three pods are new |
  | `DRAIN_LEADER_NODE` | `kubectl drain` of the leader pod's node, held 5 s, then `uncordon` | another pod leads; the evicted pod is not running during the drain; it comes back on the **same** node (its volume is local there) |
  | `DELETE_ALL_PODS` | every pod deleted at once | all three pods are new; **every key of the four earlier rounds still reads as it did at the end of its round** |

  In each: 4 clients that follow the leader and one pinned reader per pod for 3 s, the fault, until all pods are ready again and 5 s more, then a final read of every key. Checked as planned: linearizable history, every acknowledged write readable, at least 20 acknowledged writes, identical Raft logs once quiet; and, beyond the plan, **a write acknowledged after the cluster was whole again**, so a round whose clients ran out of work during the fault cannot pass by doing nothing. 64 keys (24 in `DockerChaosIT`): these rounds last longer, and a key must stay below the checker's 100 operations.
- **`KubeCluster`** drives `kubectl`. Each pod is reached through its own `kubectl port-forward` on a fixed local port. A forward is tied to one pod, and a recreated pod is a new pod under the same name, so a supervisor thread compares every 300 ms each forward with the pod of that name (by UID). It replaces the forward once the new pod runs, starts again any forward that exits, and resets the reconnect backoff of a failed channel. Pod states come from one `kubectl get pods` with a JSONPath template (no double quotes in it: Java on Windows hands them to `kubectl` unescaped).
- **Raft logs** are copied with `kubectl exec <pod> -- cat`, byte for byte, instead of `kubectl cp`. `kubectl cp` needs `tar` in the image and takes a `C:` path for a pod name.
- **Shared with `DockerChaosIT`**: the clients' loops, the lost-write check and the only real-time wait moved to `ChaosChecks`; `DockerChaosIT` behaves as before.
- **Found while building it: data outlives a run.** Unlike the Docker cluster, the Kubernetes cluster and its volumes stay between runs, so a second run with the same key and value names read values from the first. The checker rightly called that non-linearizable: a value was read before this run had written it. Every key and value now starts with a run ID (the start time in base 36).
- **Mutation check** (not committed): Get served locally on a node that believes it leads, without ReadIndex. **Caught in 3 of 3 runs, always in `DELETE_ALL_PODS`**, "NOT linearizable". After every pod restarted, the new leader answered before applying its log: a read returned "absent" for a key whose write had been acknowledged before the restart. The single-pod rounds did not catch it: the new leader there has usually applied everything by the time a client reaches it. The plan asked for a failing round; there is one, but only in this round, which is the expected kind of stale read on Kubernetes (no partitions, unlike milestone 4).
- **Measured** on kind (Docker Desktop, about 2.8 GB; through `kubectl port-forward`), three clean runs:

  | Round | Longest stretch without an acknowledged write | Until all pods ready |
  |---|---|---|
  | `DELETE_LEADER` | 326–735 ms | 6.3–6.7 s |
  | `DELETE_RANDOM_POD` (a follower twice, the leader once) | 160–381 ms | 5.6–6.7 s |
  | `ROLLING_RESTART` | 509–626 ms | 14.4–17.9 s (the whole rollout) |
  | `DRAIN_LEADER_NODE` | 335–751 ms | 10.9–12.5 s (5 s of it the hold) |
  | `DELETE_ALL_PODS` | 5.3–6.6 s | 6.8–8.6 s |

  A deleted or drained leader costs well under a second of writes: the pod stops on `SIGTERM`, and the others elect a new leader after one election timeout. A whole rolling restart costs no more than one leader change. With all pods gone, writes wait until the new pods have started and elected a leader. 240–680 acknowledged writes per round.

  "Longest stretch" is the longest time between two acknowledged writes in the round; "until ready" runs from the start of the `kubectl` call until all three pods are ready. The stretch across the call is not a measure of unavailability here: `kubectl delete` and `drain` return only once the pod has gone, while the clients are already writing to the new leader.

As built (step 4):

- **CI job `k8s`** (separate from `build` and `chaos`): downloads kind v0.33.0 and checks it against its published SHA-256, runs `deploy/kind/up.sh` (cluster, image, manifests, rollout), then `KubernetesIT`. *Run workflow* with `k8s_runs: N` runs the suite N times in a row and stops at the first failure. After a failure the job prints the pods, `kubectl describe` and the last 100 log lines of every pod, and keeps the failsafe reports as the artifact `k8s-reports`.
- **Series**: **10 runs in a row locally, 50 of 50 rounds passed** (Windows, Docker Desktop with about 2.8 GB, a fresh kind cluster); **10 runs in a row on CI, 50 of 50 rounds passed** (`k8s_runs: 10`, run 51385699635; about 81 s per run, plus 2 min 20 s to create the cluster). The local series measured:

  | Round | Longest stretch without an acknowledged write | Until all pods ready |
  |---|---|---|
  | `DELETE_LEADER` | 0.38–0.85 s | 4.9–7.0 s |
  | `DELETE_RANDOM_POD` (the leader 4 times, a follower 6 times) | 0.12–0.54 s | 4.6–6.5 s |
  | `ROLLING_RESTART` | 0.37–0.78 s | 13.0–16.6 s |
  | `DRAIN_LEADER_NODE` | 0.34–0.88 s | 10.2–12.8 s |
  | `DELETE_ALL_PODS` | 4.5–5.7 s | 6.5–7.7 s |

  261–730 acknowledged writes per round. On CI (a GitHub-hosted Linux runner):

  | Round | Longest stretch without an acknowledged write | Until all pods ready |
  |---|---|---|
  | `DELETE_LEADER` | 0.25–0.61 s | 4.0–4.9 s |
  | `DELETE_RANDOM_POD` (the leader 3 times, a follower 7 times) | 0.09–1.0 s | 4.0–4.8 s |
  | `ROLLING_RESTART` | 0.26–0.66 s | 11.9–12.3 s |
  | `DRAIN_LEADER_NODE` | 0.26–0.62 s | 9.5–10.9 s |
  | `DELETE_ALL_PODS` | 3.1–4.6 s | 4.1–5.9 s |

  370–1089 acknowledged writes per round. The 1.0 s is one round in which a follower was deleted; the other nine stayed at or below 0.41 s. The longest stretch can fall anywhere in the round, not only at the fault, and the test does not record where; it was not investigated further, since the numbers are measured, not asserted.
- **README**: the Kubernetes section has the test suite and the measurements; the status line and the roadmap mark milestone 5 done.
- **`docs/milestone-5-explained.sr.md`**: the milestone in Serbian, in the same eight sections as milestones 2–4. **`docs/milestone-1-explained.sr.md`** was added too, so every milestone has one.

**Stop and ask** (on top of the milestone-3 and milestone-4 rules): a Raft rule would have to change; the checker calls a history from Kubernetes non-linearizable; an acknowledged write is missing after the all-pods restart; readiness flaps while the cluster is healthy; a Kubernetes round is flaky; a fault does not take effect as intended.

### 6.4 Not in this milestone

- Leadership transfer on shutdown (`TimeoutNow`), so rolling updates do not wait for an election timeout.
- Membership changes: `replicas` must stay 3 and match `RAFTKV_PEERS`; scaling the StatefulSet is not supported (joint consensus or single-server changes would be needed).
- An address in the leader hint (`RAFTKV_ADVERTISED_ADDRESS`), TLS between nodes and clients, a Helm chart, an operator.

### 6.5 Known limits and risks

- **kind is not a cloud cluster**: node-local volumes, one machine, Docker networking. Faults on the network between nodes are milestone 4's subject and are not repeated here.
- **Resources**: Docker Desktop has about 3 GB here; 4 kind nodes and 3 JVMs need small memory limits. If the limits make the JVMs pause long enough to cause elections, that is measured and reported, not hidden by raising timeouts.
- **CI time**: creating a kind cluster takes 1–2 min; the job is separate from `build` and `chaos`.
- **`kubectl port-forward`** goes through the API server and adds latency; the measurements are relative (before and during a fault), not absolute numbers for production.

## 7. Milestone 6: snapshots and benchmarks (done)

Goal: the log no longer grows forever. Each node periodically saves the state machine to a snapshot file and deletes the log entries it covers; a follower too far behind gets the leader's snapshot (`InstallSnapshot`). Every guarantee of milestones 4 and 5 still holds with snapshots happening under faults. Then measure the cluster: write throughput and latency for 1, 3 and 5 nodes, failover time, and the effect of group commit.

### 7.1 Decisions

| Question | Decision | Why |
|---|---|---|
| When to snapshot | When **`lastApplied - snapshotIndex >= snapshotThreshold`** (`RaftConfig`, env `RAFTKV_SNAPSHOT_THRESHOLD`, default **10 000** entries). Each node decides on its own; only committed, applied entries are covered. | The Raft paper's rule (§7): every server snapshots independently. A count is deterministic in the simulation, unlike a size in bytes or a timer. Tests use a threshold of 5–50 so snapshots happen all the time. |
| Who does the work | The **Raft thread** copies the state (an immutable copy of the map, plus `lastIncludedIndex` and `lastIncludedTerm`); **one background thread** encodes it, writes and fsyncs the file; the result goes back to the Raft thread, which then compacts the log. At most one snapshot is in progress. | All Raft state is still changed by one thread; the slow part (disk) does not delay heartbeats. Copying a map of this size is fast; a copy-on-write map is not needed. |
| Snapshot file | `snapshot` in the data directory: magic `"RSNP"`, version, `lastIncludedIndex`, `lastIncludedTerm`, the entries (key, value), CRC32 of the whole file. Written as `snapshot.tmp`, fsync'd, **atomically renamed**, directory fsync'd. A bad CRC or version refuses to start (not crash damage: the rename is atomic). | A crash at any point leaves either the old snapshot or the new one, never half of one. Same rules as `RaftLog`: torn data is cut, wrong data stops the node. |
| Log compaction | `RaftLog` gets a **base** (`baseIndex`, `baseTerm`) in a new file header (**version 2**; a version-1 file is read as base 0, 0). `compactUpTo(index, term)` writes the entries after `index` to `raft-log.tmp`, fsyncs, renames over `raft-log`. **Order on disk: snapshot first, then the log.** `termAt(baseIndex)` returns `baseTerm`; an entry at or below the base is gone. | Rewriting the short tail is simple and the tail is small right after a snapshot (no segments to manage). With the snapshot written first, a crash between the two leaves a snapshot plus a longer log, which recovery handles; the reverse order could lose entries. |
| Restart | Load the snapshot into the state machine, set `commitIndex = lastApplied = lastIncludedIndex`, then the log after the base. If the log's base is below the snapshot (crash before compaction), the covered entries are skipped; if the log ends before the snapshot index, it is treated as empty after the snapshot. | A snapshot holds only committed entries, so its index is a safe commit index after a restart. |
| `InstallSnapshot` | A new RPC on the `Raft` service, as in the paper (§7): `term`, `leader_id`, `last_included_index`, `last_included_term`, `offset`, `data`, `done`. **Chunks of 1 MiB** (gRPC's default limit is 4 MiB). Sent when a follower's `nextIndex <= baseIndex`. The follower writes chunks to `snapshot.tmp` in order (a chunk at the wrong offset is refused with the expected offset, so the leader restarts or resumes); on `done` it replaces its snapshot, keeps its log after `last_included_index` only if its entry there has `last_included_term`, otherwise deletes the whole log, and loads the snapshot into the state machine. | The paper's design, so reviewers recognise it. Chunks keep one message under the gRPC limit whatever the state size. Term checks and the election timer reset exactly as for `AppendEntries`. |
| Client view | **Unchanged.** No new client RPC, error or field. `KvStateMachine` gains `snapshot()`/`restore()`. | Snapshots are internal. |
| Group commit | The leader stops doing one fsync per `Put`: proposals that arrive while a write is being prepared are appended to the log **in one batch with one fsync** (a flush task on the Raft thread, run after the queued proposals). fsync stays on the Raft thread. Measured before and after on the same machine. | The biggest limit found in milestone 3 (~52 writes/s, one fsync per write, §4.9). Moving fsync off the Raft thread is a larger change and stays future work if batching is enough. |
| Benchmarks | A small Java load tool (`bench` Maven profile, not JMH: the cost is network and disk, not JVM code) against the Docker cluster: N clients doing `Put`s for a fixed time, then reads. Reported: writes/s, p50/p99/max latency, for **1, 3 and 5 nodes**, before and after group commit; **failover time** = from killing the leader to the first acknowledged write on the new one, 20 times. Results in `docs/BENCHMARKS.md` with the machine described. | Docker is the environment every reader can reproduce; kind adds `port-forward` latency (§6.5). The numbers are relative (Docker Desktop on Windows), and the document says so. |

### 7.2 What has to stay true (and is tested)

- **No acknowledged write lost** when snapshots, compaction and `InstallSnapshot` happen under the hostile network of milestone 4, and under the Docker and Kubernetes faults of milestone 5 (both suites run with a small threshold, so every round crosses several snapshots).
- **State Machine Safety**: every node applies the same command at each index; a node that installs a snapshot ends with the same state as one that applied the entries.
- **A snapshot never covers an uncommitted entry.**
- **Crash at any point** of snapshot writing or compaction loses nothing (unit tests that stop between the steps, as in milestone 1).
- Linearizable histories everywhere, as before.

### 7.3 Steps

Each step is a branch `milestone-6/<step-name>` and a pull request.

| # | Branch | What | Main tests and checks |
|---|---|---|---|
| 1 | `snapshot-file` (done) | `SnapshotFile` (format, atomic write, load); `StateMachine.snapshot()/restore()`; `KvStateMachine` implements them | unit tests: round trip, empty state, crash before the rename leaves the old snapshot, corrupt CRC / unknown version refused, a stray `snapshot.tmp` ignored |
| 2 | `log-compaction` (done) | `RaftLog` version 2 with a base and `compactUpTo`; `RaftNode` takes snapshots at the threshold (copy on the Raft thread, write in the background, compact after) and restarts from snapshot + log; `RAFTKV_SNAPSHOT_THRESHOLD` | unit tests: version-1 file opens, compaction keeps the tail, crash between snapshot and compaction, restart from snapshot; the simulations with threshold 5–50 (elections, replication, hostile network, histories) stay green; **mutation: snapshot up to `lastIndex` instead of `lastApplied` must fail a test** |
| 3 | `install-snapshot` (done) | the RPC (proto, `GrpcRaftTransport`, `RaftService`), leader side (send when `nextIndex <= baseIndex`, chunks, resume), follower side (`InstallSnapshotHandler`) | handler unit tests (stale term, wrong offset, duplicate and reordered chunks, matching vs conflicting suffix); simulation: a follower cut off across several snapshots rejoins and matches; hostile-network runs; **mutations: a follower that keeps its log suffix when the term at `last_included_index` differs, and one that does not reset its election timer, must each fail a test** |
| 4 | `group-commit` (done) | batched appends on the leader | unit tests: several proposals in one batch, one fsync (counted), each completes at its own index, a failed write fails the whole batch; all existing suites green; throughput measured before and after |
| 5 | `benchmarks` (done) | the load tool (`bench` profile), 5-node compose file, `docs/BENCHMARKS.md`, failover measurement | the tool's own unit tests (percentiles, report); every number in the document comes from a run in the repo |
| 6 | `wrap-up` (done) | Docker chaos and Kubernetes suites with a small threshold, README (status: complete), DESIGN, `docs/milestone-6-explained.sr.md`, CV bullet | Docker chaos and the Kubernetes suite N times in a row each, locally and on CI, with snapshots happening in every round |

As built (step 1):

- **`Snapshot`** (package `log`): `lastIncludedIndex`, `lastIncludedTerm` and the state machine's bytes; refuses a negative index or term and a term of 0 for any index but 0.
- **`SnapshotFile`**: the format of §7.1 (`"RSNP"`, version 1, index, term, length, data, CRC32 over everything before it). `write` goes through `snapshot.tmp`, fsync, atomic rename, directory fsync; `load` deletes a leftover `snapshot.tmp` and **throws** on a bad checksum, magic, version, length or index/term pair, so a node never starts without the snapshot its compacted log depends on.
- **`AtomicFiles.moveIntoPlace`**: the rename and directory fsync, shared with `PersistentState`, which now uses it (no change in behaviour).
- **`StateMachine`** gains `snapshot()` (on the Raft thread: capture only; returns an encoder that may run on another thread) and `restore(lastIncludedIndex, data)`. **`KvStateMachine`**: `snapshot()` copies the map (values are never changed in place, so they are shared); the encoding is a version byte, a count and the keys **in sorted order**, so equal states give equal bytes on every node. `restore` decodes fully first and refuses bad data (unknown version, short or trailing bytes, a key that is not UTF-8 or appears twice) without touching the state, then swaps in the new map in one step: a reader on another thread sees the old state or the new one, never a mix.
- Tests: `SnapshotFileTest` (12: round trips, replacement, crash before the rename, stray temp file, flipped byte, truncation, wrong magic / version / length / term with a valid checksum) and 6 new tests in `KvStateMachineTest` (restore equals applying the entries, apply continues after the snapshot index, the encoder keeps the state of its moment, equal states encode equally, empty state, bad data refused with the state unchanged). Nothing calls snapshots yet; that is step 2.

As built (step 2):

- **`RaftLog` version 2**: the header holds `baseIndex` and `baseTerm`; `lastIndex`, `lastTerm`, `termAt`, `entry`, `entriesFrom` and `truncateFrom` count from the base (`termAt(base)` is the base term; below it is gone). `compactUpTo(index, term)` checks the term at `index`, writes the entries after it to `raft-log.tmp`, fsyncs and renames over the log (the open file is closed first: Windows cannot rename over an open file). `resetTo(index, term)` empties the log after a new base (for a log that does not hold the snapshot's last entry; step 3 uses it for `InstallSnapshot`). A leftover `raft-log.tmp` is deleted on open. A version-1 file opens with base 0 and keeps being appended to as it is; its first compaction rewrites it as version 2. An impossible base on disk (index without term) refuses to open.
- **`RaftConfig.snapshotThreshold`** (0 = never), **`SnapshotStore`** (load/save; `inDirectory(dir)` uses `SnapshotFile`), and a second `RaftNode` constructor with the store and a **snapshot writer** (`Executor`). The old constructor stays for nodes without snapshots and refuses a threshold.
- **Taking a snapshot** (`RaftNode.maybeTakeSnapshot`, after every apply): when `lastApplied - snapshotIndex >= threshold` and none is in progress, the Raft thread captures `lastApplied`, its term and `stateMachine.snapshot()`; the writer encodes and saves; back on the Raft thread the log is compacted to it, and the next snapshot starts at once if the threshold is reached again. A failed save, an `Error` such as `OutOfMemoryError` included, stops the node (fail-stop, like a failed log write). A snapshot saved after the node stopped is not compacted to; the next start does it.
- **Start** (`recoverFromSnapshot`, on the Raft thread before the first timer): no snapshot but a base above 0, or a base past the snapshot, stops the node (entries would be missing). Otherwise, if the log still holds the snapshot's last entry it is compacted up to it (crash between saving and compacting), and if not, the log is started again after it; the state machine is restored, and `commitIndex = lastApplied = snapshot index`.
- **Follower** (`AppendEntriesHandler`): a request that starts below the base is checked from the base on (everything up to it is committed, so it matches every leader); entries up to the base are skipped. A leader with another term at the base contradicts a committed entry: `IllegalStateException`, the node stops. The conflict index never goes below base + 1.
- **Leader**: a follower whose `nextIndex` is at or below the base gets nothing until step 3 adds `InstallSnapshot`. That is why **the default threshold stays 0 (off) in this step**, in `RaftKvServer` (`RAFTKV_SNAPSHOT_THRESHOLD`, default 0) and in the simulations; step 3 turns it on (default 10 000) and runs the simulations with thresholds of 5–50. **Deviation from the step table**: the simulations with small thresholds move from step 2 to step 3, because without `InstallSnapshot` a follower that falls behind a compacted leader could never catch up, so those runs would fail for a reason that is not a bug.
- `RaftKvServer`: snapshots in the data directory, a daemon writer thread `snapshot-<id>`; `stop()` lets a snapshot being written finish.
- Tests: `RaftLogTest` +10 (compaction, restart, everything compacted, reset, unfinished compaction, torn tail after a base, version-1 file, impossible base, records that do not continue the base); `RaftNodeSnapshotTest` (13: threshold and compaction, state of the moment, one at a time, off by default, follower snapshots only applied entries, leader skips a follower behind the base, restart from snapshot + log, snapshot saved after a stop, commit index from the snapshot, missing or overtaken snapshot stops the node, failed save stops it); `AppendEntriesHandlerTest` +4; `RaftConfigTest` +1; `RaftKvServerTest` +2 (24 writes with threshold 5, restart, every value back, log compacted; the environment variable).
- **Mutation** (snapshot up to `raftLog.lastIndex()` instead of `lastApplied`): `aFollowerNeverSnapshotsEntriesThatAreNotCommitted` fails ("expected 3 but was 5"). Reverted.

As built (step 3):

- **RPC** `InstallSnapshot` on the `Raft` service (`raft.proto`): `term`, `leader_id`, `last_included_index`, `last_included_term`, `offset`, `data`, `done`; the response has `term`, **`installed`** (the follower holds the snapshot's state) and **`next_offset`** (the chunk it wants next; 0 = start again). `GrpcRaftTransport` gives it a 2 s deadline (a chunk may take longer than a 100 ms heartbeat call); `RaftService` hands it to the node like the other RPCs.
- **Leader** (`RaftNode.sendSnapshotChunk`): a follower whose `nextIndex` is at or below the log base gets the **latest snapshot, kept in memory** (set when one is saved, restored or installed), in chunks of `RaftConfig.snapshotChunkBytes` (1 MiB). One chunk is in flight per follower; the next goes as soon as the previous is answered; heartbeats resend an unanswered chunk only after `electionTimeoutMax`, so reads (which also trigger sends) do not flood the follower. `installed` sets `matchIndex` to the snapshot index (it counts for commits) and `nextIndex` after it; `AppendEntries` continue from there. Answers also count for ReadIndex confirmations, like `AppendEntries` answers.
- **Follower** (`handleInstallSnapshot`, `SnapshotReceiver`): the term rules, the election timer reset and the leader hint are those of `AppendEntries`; malformed requests (no index, no term, a snapshot term after the leader's) are refused. A snapshot at or below the commit index is answered `installed` without changes. Chunks are put together in memory: offset 0 starts a snapshot; any other chunk is taken only if it continues the one being received exactly (index, term and offset); otherwise the reply names the offset wanted. A snapshot with the same index and term is the same bytes from any leader (equal committed states encode equally), so a new leader may continue one. On the last chunk the snapshot is **saved first**, then the log is compacted up to it if the follower's entry at that index has the snapshot's term (the entries after it are kept), and otherwise **reset** after it; then the state machine is restored and `commitIndex = lastApplied = index`. While the node's own snapshot is being written (same file), the chunk is refused and comes again later.
- **On by default**: `RAFTKV_SNAPSHOT_THRESHOLD` defaults to **10 000**. The test constructor of `RaftKvServer` still has none.
- **Simulation**: `SimulatedCluster.withSnapshots(threshold, chunkBytes)`; the snapshot writer runs 1–5 ms later on the simulated clock and never if the node crashed first. New invariants: a restored state (restart or `InstallSnapshot`) must equal the committed entries up to its index applied to an empty state machine; a log base must have the committed entry's term; Log Matching and Leader Completeness count from the bases. **`ClusterSnapshotTest`** (calm and hostile network, 15 seeds each, threshold 5–50 and chunks of 8–256 bytes drawn per seed): a follower cut off across several snapshots catches up through `InstallSnapshot`; a crashed follower restarts from its snapshot and gets the leader's newer one; a deposed leader with uncommitted entries is overwritten; all nodes restart and every acknowledged write is there. **`ClusterWorkloadTest`**: every fourth seed (3 nodes, hostile network, crashes and partitions, linearizability checker) takes snapshots every 5–50 entries in chunks of 16–256 bytes; over 40 seeds by hand, all 10 such runs had at least one `InstallSnapshot` (17 installs, 12 restores on restart).
- **Mutations**: (a) keeping the log after the snapshot without comparing the term at its index: `aFollowerDeletesItsWholeLogIfItsEntryAtTheSnapshotIndexHasAnotherTerm` fails (`compactUpTo` refuses "Entry 3 has term 1, not 2"); the simulations did not reach this case. (b) no election timer reset on a chunk: `snapshotChunksResetTheElectionTimer` fails ("expected FOLLOWER but was PRE_CANDIDATE"). Both reverted.
- **Deviation**: chunks are assembled in memory, not in `snapshot.tmp` as §7.1 says; the whole snapshot is in memory anyway (§7.5), and the complete one is written through `SnapshotFile` (temp file, fsync, rename) like any other.
- Tests: `RaftNodeSnapshotTest` +13 (leader: chunks in order, resend timing, resend after a failure from the follower's offset, an installed snapshot counts for the commit index, a newer term steps down; follower: chunks installed, matching suffix kept, conflicting log deleted, wrong offset / other snapshot / repeated chunk, stale leader, malformed requests, already covered, timer reset, own snapshot in progress), `SnapshotReceiverTest` (6), `GrpcRaftTransportTest` +1 (a chunk over real gRPC), `RaftConfigTest` +1, `ClusterSnapshotTest` (120 runs).

As built (step 4):

- **`RaftNode.propose`** no longer writes at once: the proposal joins a **batch**, and the first one of a batch queues a flush task on the Raft thread. The flush runs after every task already queued, so the proposals that arrived meanwhile (for example while the previous fsync ran) are appended together with **`RaftLog.append(List)`: one fsync**, then sent in one `AppendEntries` per follower. Indexes follow the order of the proposals. Client-visible results are unchanged: a proposal completes when its entry is applied, as before.
- **Failures**: if the leader steps down or stops before the flush, the batch was never written, so it fails with `NotLeaderException` (stepped down) or `IllegalStateException` (stopped), as a proposal to a follower or a stopped node does. A failed write fails the whole batch with `OutcomeUnknownException` and stops the node, as a failed single write did.
- **`RaftConfig.groupCommit`** (on by default) and **`RAFTKV_GROUP_COMMIT`** (`true` / `false`, anything else refused): off writes each proposal on its own, so the benchmarks of step 5 can compare both on the same build. `RaftLog.appendSyncs()` counts fsyncs of appends, for tests and measurements.
- **Check-quorum** (added in this step, approved by the owner as a stop-and-ask decision): the first full run with group commit failed `ClusterWorkloadTest` seed 33 (5 nodes) on the "vacuous history" check, with 36 successful operations where at least 50 are needed. Linearizability, the invariants and acknowledged writes were all fine. Group commit had shifted the simulated timing, so that seed drew a different fault schedule: 9 of 10 faults left the leader in a minority partition. Such a leader stayed leader until it heard a newer term, and clients that followed it waited for their 1 s timeout while the majority already had a new leader. With group commit off, the same seed passed with 353 operations, and over 200 seeds the totals differed by 2.3%. The fix is in Raft, not in the test: **a leader that has not had an answer in its term from a majority (itself included) within `electionTimeoutMax` steps down on its next heartbeat** (Ongaro's dissertation §6.2). It keeps its term (no election starts from it) and fails its waiting proposals as any step-down does (`OutcomeUnknownException`, or `NotLeaderException` for a batch not yet written); its clients get `NotLeader` and try another node. A new leader gets one full window first. Failed calls are not answers; any answer in its term is, accepted or not, as for ReadIndex. Stepping down is always safe, so no safety argument changes; liveness is what improves. Tests: `RaftNodeCheckQuorumTest` (7: nobody answers, a majority answers, one window after the last answer, 2 of 5 is not enough, failed calls, proposals failed and refused, a single node never steps down). Three older unit tests whose peers never answered now have one peer answer heartbeats (the checks themselves are unchanged). Two simulations asserted the old behavior on purpose and now assert the new one: `ClusterElectionTest` (d) checks that the cut-off old leader steps down within `electionTimeoutMax` + one heartbeat while keeping its term (it used to check that it was still leader), and `ClusterReplicationTest.leaderInAMinorityCannotCommit` checks that it steps down and fails the logged write with `OutcomeUnknownException` (it used to check that it was still leader and the write still waiting). Neither commits anything, as before. Over the 200 workload seeds, successful operations rose from 61 385 to 75 256 (+22%), and the lowest per seed from 36 to 94. Mutation: no check-quorum fails 5 of the 7.
- **Deviation**: the before/after throughput is measured in step 5 with the benchmark tool, not in this step. A single client writing one key after another gains nothing from group commit (there is never more than one proposal waiting), so the measurement needs concurrent clients, which is what the tool provides.
- Tests: `RaftNodeGroupCommitTest` (8: one fsync for proposals waiting together, one each with it off, a later proposal in the next batch, one `AppendEntries` per follower for a batch, step-down and stop before the flush, a failed write, the default); `RaftKvServerTest` +1 (the flag). Every simulation runs with group commit on.

As built (step 5):

- **Tool** (test code, package `bench`): `LoadRunner` (closed-loop clients on their own threads, which start together; warm-up and a measured period on an injected clock; only operations that start in the measured period count; failures counted by kind), `Latencies` (nearest-rank percentiles), `LeaderClient` (gRPC, follows the leader named in `raftkv-leader-id`, otherwise moves to the next node; three rounds over all nodes before giving up), `BenchReport` (the Markdown tables). **`BenchmarkIT`**, in the `bench` Maven profile and never on CI, starts a fresh `DockerCluster` for each of 1, 3 and 5 nodes, with group commit off and then on. It runs 16 clients doing `Put`s of 100-byte values (5 s warm-up, 20 s measured), then `Get`s. It records leaders elected during each measurement by counting `became LEADER` in the containers' logs. Failover on 3 nodes: `docker kill` the leader, then time until a survivor acknowledges a `Put`, 20 times. `DockerCluster` takes extra environment variables (here `RAFTKV_GROUP_COMMIT`) and counts lines in the nodes' logs. `docker-compose.cluster5.yml` gives a 5-node cluster to try by hand.
- **Results** (`docs/BENCHMARKS.md`, raw output in `docs/benchmarks/`): group commit gives about 8× more `Put`/s on one node (158 → 1 243) and about 4× on 3 and 5 nodes (65 → 251, 59 → 233). Reads are about 9 600/s on one node and about 4 400–4 900 and 3 100/s on 3 and 5 nodes. Failover has a median of 511 ms and a maximum of 681 ms over 20 rounds. Docker Desktop on Windows; relative numbers.
- **Repeatability**: three full runs and a partial fourth (stopped when the machine ran low on memory). The gain from group commit holds in every run (8–10× on one node, 4–5× on 3 and 5); absolute numbers move by up to about 30% between runs 3 and 4, and one configuration each in runs 1 and 2 reached only about 50–60% of what the others gave. Runs 1 and 2 had failed `Put`s (64, 63 and 32 in three configurations) before the tool recorded failure kinds and new leaders. Runs 3 and 4 had none and no leader change, so the cause was not observed; the document reports this. Two first failover rounds took 2.6 and 3.1 s; the others took 0.43–0.71 s.
- Tests: `LatenciesTest` (4), `LoadRunnerTest` (3), `BenchReportTest` (2), `LeaderClientTest` (3, in-process gRPC: following the named leader, moving on, giving up).

As built (step 6):

- **Docker chaos suite with snapshots**: the nodes run with `RAFTKV_SNAPSHOT_THRESHOLD=50` (`DockerCluster` takes extra environment). After each round, once the logs agree, the round must have moved the highest log base past where the previous round left it, so **every round takes snapshots**. The round's report line gives every node's log base and the `InstallSnapshot`s so far (counted in the containers' logs). Locally: **11 runs in a row, 66/66 rounds green**. In the run with the report, every round had at least one `InstallSnapshot` (13 in all) and the bases advanced 451 → 2 966.
- **Kubernetes suite with snapshots**: `SNAPSHOT_THRESHOLD=50 deploy/kind/up.sh` sets `RAFTKV_SNAPSHOT_THRESHOLD` on the StatefulSet (the manifests keep the default 10 000); the CI job does the same. Same per-round check; the starting point is read from the pods' logs when the suite starts, because the cluster and its volumes outlive a run. Locally: **10 runs in a row, 50/50 rounds green**, the highest base growing from 2 413 to 25 911 over the runs. The longest stretch without an acknowledged write matches milestone 5 (deleted leader 0.33–0.70 s, was 0.38–0.85 s; all pods deleted 4.4–5.1 s, was 4.5–5.7 s). The run was made with `MAVEN_OPTS=-Xmx400m -DargLine=-Xmx400m`; without a cap the machine (7.8 GB, kind using 2.2 GB) ran out of memory.
- **On CI** (manual run with `runs = 10`, `k8s_runs = 10`): **10 Docker chaos runs in a row (60/60 rounds) and 10 Kubernetes runs in a row (50/50 rounds), all green**, with at least one `InstallSnapshot` in every one of the 60 Docker rounds. On Kubernetes, a deleted leader cost 0.25–0.68 s without an acknowledged write and deleting all pods 2.9–3.4 s.
- **Comparing compacted logs**: each node compacts at its own point, so "the logs are identical" became `ChaosChecks.logsDisagree` over `NodeLog`s (base and the entries after it). The nodes must agree on the last index and on every entry after the highest base, and at that base every node that still holds the entry must have the base's term. `NodeLogTest` (6).
- **Check run of the benchmark** (promised when step 5 was merged; run 5 in `docs/BENCHMARKS.md`, the tool now records failure kinds and new leaders): no failed operation and no new leader, and throughput in line with runs 1–4 (1 286 / 277 / 291 `Put`/s with group commit on 1 / 3 / 5 nodes). The failed writes of runs 1 and 2 were not seen again. The first failover round was slow again (3.2 s, as in run 2); the cause was not investigated.
- `docs/milestone-6-explained.sr.md`, README status complete.

**Stop and ask** (on top of the earlier rules): a Raft rule outside snapshots would have to change; a planned mutation does not fail; any check finds a lost acknowledged write or a non-linearizable history; group commit changes what clients see; a benchmark number cannot be reproduced.

### 7.4 Not in this milestone

- fsync off the Raft thread, segmented logs, snapshot compression, streaming a snapshot without a full copy in memory.
- Leadership transfer, membership changes, client sessions (exactly-once writes) — listed in §6.4 and §4.9.

### 7.5 Known limits and risks

- **The whole state is copied in memory** for a snapshot and held whole by a follower installing one. Fine for this store's size; a production store would stream it.
- **Benchmarks on Docker Desktop on Windows** measure this machine (fsync through a VM); the document reports them as relative numbers.
- **CI time**: snapshots in the simulations add little; benchmarks run by hand, not in CI.

### 7.6 Audit after milestone 6

Every milestone was checked again against its promises (branch `milestone-6/audit`). What was wrong and is fixed, each with a test that failed before:

- **Damage in the middle of the log** cut acknowledged entries silently; the log now refuses to open (section 2).
- **State found on start was not forced to disk** (log records, the rename of `raft-state`), and a **failed directory fsync** was only logged at debug level. Both could undo something the node had already answered for. The same error now also stops the node when a snapshot or a log compaction is written.
- **`AppendEntries` had no size limit**: several 1 MiB values in one request passed gRPC's 4 MiB limit, so followers refused it and the leader lost its majority. A request now carries at most 1 MiB of entries, or one larger entry (§4.4).
- **A node that stopped while starting** could report itself alive forever (section 6).
- **An `Error` while saving a snapshot** (e.g. `OutOfMemoryError`) blocked every later snapshot; it now stops the node.
- **Closing the node could interrupt a disk write**, which looked like a disk error; it now waits up to 5 s for the running work.
- **Tests that had lost their effect**: the vote-twice scenario (section 3) and the two stale-read scenarios, which check-quorum had weakened (§5.2).
- **The random workload no longer caught stale reads** (0 of 200 seeds, 16 before check-quorum). A new fault and a client that only reads bring it to 72 of 200 (§5.2).

### 7.7 After the audit: large values on slow links, data directory lock

**Large values on slow links.** A 1 MiB value needs about 210 ms at 40 Mbit/s, but every call had 100 ms, so such a write could never reach a follower there. Measured with three real servers on one machine, every node-to-node link going through a proxy limited to 40 Mbit/s (not in the repository; three `Put`s of 1 MiB, one after another, 5 s each):

| | `Put`s that succeeded | Leaders elected |
|---|---|---|
| before | 0 of 3 | 49 |
| 2 s deadline for large requests only | 0 of 3 | 35 |
| 2 s deadline, and no copy while one is on its way | **3 of 3**, about 300 ms each | 1 |

- **The longer deadline is not enough.** The leader sends unanswered entries again with every heartbeat (50 ms) and every read, and the copies fill the link. So while an `AppendEntries` above 64 KiB is unanswered, its entries are not sent again; the follower gets requests without entries. They still confirm reads, satisfy check-quorum and hold off elections. The entries go out again when the request fails, when it is 2 s old, or at once if the follower's log turns out to differ. Small requests are sent as before.
- **Limit.** It also worked at 25 Mbit/s, but not at 10 (0 of 3, 27 leaders elected). The likely reason is that heartbeats wait behind the large message in the same connection for longer than an election timeout. A second connection for large messages, or smaller pieces, would be the next step. Snapshot chunks are still sent again after 300 ms, so they need a faster link than this.

**Data directory lock.** Nothing kept a second process from opening the same data directory and writing the same log and vote. `RaftKvServer` now takes an operating system lock on the file `lock` there (`DataDirLock`) before it reads anything, and refuses to start if another node holds it. The lock ends with the process, so a crash never leaves the directory locked.

## 8. References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014. <https://raft.github.io/raft.pdf>
- Diego Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis), 2014. ReadIndex, client sessions, membership changes.
- The Raft visualization at <https://raft.github.io/>
