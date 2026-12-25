# RaftKV

[![CI](https://github.com/Ncitakovic/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/Ncitakovic/raftkv/actions/workflows/ci.yml)

A replicated key-value store in Java, built step by step on the [Raft consensus algorithm](https://raft.github.io/raft.pdf).

The goal is a small cluster (3–5 nodes) that keeps accepting reads and writes when a minority of nodes crash or get cut off from the network, **without ever losing a write it has acknowledged**. The project is a learning vehicle for distributed-systems fundamentals: consensus, replication, durability, failure detection, and testing under failure.

> **Status: complete — all 6 milestones done.** A 3-node cluster elects a leader with Raft, replicates every write to a majority before acknowledging it, serves linearizable reads, compacts its log with snapshots (sent to lagging followers with `InstallSnapshot`) and batches writes with group commit. All of this is checked by a linearizability checker under simulated, Docker and Kubernetes faults, and measured in [docs/BENCHMARKS.md](docs/BENCHMARKS.md). See the [roadmap](#roadmap).

## What works today

- **Leader election (Raft)**: nodes exchange `RequestVote`/`AppendEntries` over gRPC ([`raft.proto`](src/main/proto/raft.proto)), elect one leader per term with randomized timeouts, and replace a failed leader in about 0.25 s. The term and vote are fsync'd before any reply. PreVote keeps a restarted or reconnected node from disrupting a healthy leader. Check-quorum makes a leader cut off from the majority step down within 0.3 s, so its clients are sent to the new one.
- **Simulation tests**: 3- and 5-node clusters in one JVM on a fake clock, with crashes, restarts, partitions and client writes, on a calm and on a hostile network (delays longer than the election timeout, reordering, duplicated requests), 50 seeds per scenario and network. After every step they check the Raft safety properties: one leader per term, Log Matching, committed entries never change, State Machine Safety, Leader Completeness, and that acknowledged writes are committed. Includes the Raft paper's Figure 8 case.
- **Linearizability checker** (test code): a Wing–Gong / Knossos-style search over client histories, per key, where operations with an unknown outcome stay open (they may take effect at any point after their call, or never). It checks the histories of concurrent simulated clients (retries, timeouts, leader hints) under random crashes, restarts and partitions on the hostile network, 200 seeds in CI, and catches a store that serves reads locally without ReadIndex.
- **Log replication (Raft)**: every `Put`/`Delete` goes through the leader's log and is acknowledged only after a majority has fsync'd it and it is applied. A follower answers `FAILED_PRECONDITION` with the leader's ID in the `raftkv-leader-id` trailer. A write whose leader changed before it committed gets `UNAVAILABLE` "outcome unknown", never a false "failed".
- **Linearizable reads (ReadIndex)**: `Get` is answered by the leader only after a majority confirms it still leads, and only once it has committed an entry of its own term, so a deposed leader never serves stale data.
- **Docker chaos tests**: a real 3-node cluster in containers (Testcontainers); the leader or a random node is killed, paused or cut off from its peers while concurrent clients write and read over gRPC. Every round's history must be linearizable, every acknowledged write readable, and the nodes' logs identical. They run in their own CI job; 10 runs in a row passed both locally and on CI.
- **Kubernetes**: a StatefulSet with a volume per pod, gRPC liveness and readiness probes (ready = part of a quorum), a PodDisruptionBudget and the "restricted" Pod Security Standard. On kind, a test suite deletes the leader pod, a random pod and all pods at once, rolls a restart through the cluster and drains the leader's node, while concurrent clients write and read; every round's history must be linearizable and no acknowledged write may be lost. It runs in its own CI job.
- **Snapshots and log compaction (Raft §7)**: every 10 000 applied entries a node saves its state to a checksummed `snapshot` file (written atomically) and only then cuts the log entries it covers. A restart loads the snapshot and replays only the rest. A follower that needs entries the leader has already cut gets the leader's snapshot in chunks (`InstallSnapshot`). It keeps the log after the snapshot only if the terms match. Checked in the simulation (a restored state must equal the committed entries replayed) and by the Docker and Kubernetes suites, which take snapshots in every round.
- **Group commit**: the leader appends the proposals waiting on its Raft thread with one `fsync` and one `AppendEntries` per follower. Clients see the same results as without it.
- **Benchmarks** ([docs/BENCHMARKS.md](docs/BENCHMARKS.md)): a load tool (`./mvnw verify -Pbench`) against 1-, 3- and 5-node clusters in Docker. Group commit gives about 8× more writes per second on one node and about 4× on three and five nodes. Failover takes a median of about 0.5 s, from killing the leader to the first acknowledged write. These are relative numbers from Docker Desktop on Windows.
- **gRPC API**: `Put`, `Get`, `Delete` ([`kv.proto`](src/main/proto/kv.proto)), plus the standard gRPC health and reflection services. Health has two checks: `""` (liveness: the process runs; `NOT_SERVING` after a fail-stop) and `raftkv-quorum` (readiness: the node leads or knows the leader of its term).
- **Durable Raft log**: entries are checksummed and `fsync`'d before a node acknowledges them. On startup a torn tail (from a crash mid-write) is detected by CRC32 and cut; a damaged record with intact ones after it, or anything else a crash cannot produce, refuses to open instead of losing data.
- **One code path**: without peers, a node is a one-member Raft cluster: same log, same commit and read path, with a majority of one.
- **Container-ready**: multi-stage Docker image running as a non-root user, configured by environment variables.
- **Tests**: log recovery (torn and corrupted records), one test per Raft rule (votes, `AppendEntries`, commit, ReadIndex), every gRPC status code, and a single-node server end to end over real gRPC, including a restart.

## Quick start

Requirements: Java 21 (Maven is downloaded by the included wrapper), or just Docker.

```bash
# Build and run the tests
./mvnw verify                            # on Windows: mvnw.cmd verify

# Run locally
java -jar target/raftkv.jar            # listens on :50051, stores data in ./data

# Or with Docker
docker compose up --build
```

Talk to it with [grpcurl](https://github.com/fullstorydev/grpcurl) (reflection is enabled, so no proto file is needed):

```bash
# Values are bytes, so they are base64 in JSON ("Tmlrb2xh" = "Nikola")
grpcurl -plaintext -d '{"key":"user:1","value":"Tmlrb2xh"}' localhost:50051 raftkv.v1.KeyValue/Put
grpcurl -plaintext -d '{"key":"user:1"}'                       localhost:50051 raftkv.v1.KeyValue/Get
grpcurl -plaintext -d '{"key":"user:1"}'                       localhost:50051 raftkv.v1.KeyValue/Delete
grpcurl -plaintext localhost:50051 grpc.health.v1.Health/Check
```

Restart the server (or the container) and the data is still there.

### Configuration

| Variable           | Default  | Meaning |
|--------------------|----------|---------|
| `RAFTKV_PORT`      | `50051`  | Client gRPC port (`KeyValue` API) |
| `RAFTKV_DATA_DIR`  | `./data` | Directory holding the log, the Raft state (`raft-state`) and the snapshot |
| `RAFTKV_PEERS`     | (unset)  | Cluster members, e.g. `b=raftkv-b:50052,c=raftkv-c:50052`. May include this node (its own entry is ignored), so all members can share one setting. Unset: a one-member Raft cluster |
| `RAFTKV_NODE_ID`   | (unset)  | This node's ID; required with `RAFTKV_PEERS` |
| `RAFTKV_RAFT_PORT` | `50052`  | Node-to-node gRPC port (`Raft` service) |
| `RAFTKV_SNAPSHOT_THRESHOLD` | `10000` | Take a snapshot (file `snapshot` in the data directory) every this many applied entries and delete the log entries it covers; a follower that falls behind the leader's snapshot receives it (`InstallSnapshot`). `0` = never |
| `RAFTKV_GROUP_COMMIT` | `true` | A leader writes the proposals waiting on its Raft thread with one fsync; `false` = one fsync per write (for comparing) |

## Run a 3-node cluster

[`docker-compose.cluster.yml`](docker-compose.cluster.yml) starts nodes `a`, `b` and `c` (containers `raftkv-a`, `raftkv-b`, `raftkv-c`), each with its own data volume. Every role change is logged as `node {id} became {ROLE} in term {term}`.

```bash
docker compose -f docker-compose.cluster.yml up --build -d

# Watch the elections (Ctrl+C stops watching, not the cluster)
docker compose -f docker-compose.cluster.yml logs -f | grep became
```

Within about a second exactly one node logs `became LEADER`:

```
node a became PRE_CANDIDATE in term 0     # timed out: "would you vote for me?"
node a became CANDIDATE in term 1         # a majority said yes: real election
node b became FOLLOWER in term 1
node a became LEADER in term 1
```

Kill the leader and watch the others elect a new one in a higher term (here `a` was the leader):

```bash
docker stop raftkv-a
#   node b became PRE_CANDIDATE in term 1
#   node b became CANDIDATE in term 2
#   node c became FOLLOWER in term 2
#   node b became LEADER in term 2
```

Bring the old leader back. It remembers its old term and vote from disk, and follows the new leader; there is no new election:

```bash
docker start raftkv-a
#   PersistentState - Loaded Raft state: term 1, votedFor a
#   node a became FOLLOWER in term 1          # then follows b in term 2
```

Stop and remove everything, including the data volumes:

```bash
docker compose -f docker-compose.cluster.yml down -v
```

The client API is published on ports 50051 (a), 50061 (b) and 50071 (c). Only the leader serves it. With [grpcurl](https://github.com/fullstorydev/grpcurl) (here `a` is the leader; values are bytes, so JSON shows them in base64: `MQ==` is `1`):

```bash
grpcurl -plaintext -d '{"key":"x","value":"MQ=="}' localhost:50051 raftkv.v1.KeyValue/Put
#   { "index": "2" }                       # index 1 is the leader's NOOP

grpcurl -plaintext -v -d '{"key":"x"}' localhost:50061 raftkv.v1.KeyValue/Get
#   raftkv-leader-id: a                    # b is a follower: it names the leader
#   Code: FailedPrecondition

docker stop raftkv-a                     # b or c takes over; say b
grpcurl -plaintext -d '{"key":"x"}' localhost:50061 raftkv.v1.KeyValue/Get
#   { "found": true, "value": "MQ==" }     # the acknowledged write survived
```

> **Windows:** if `up` fails with `ports are not available ... 50061`, Hyper-V has reserved that port range (`netsh int ipv4 show excludedportrange protocol=tcp`). Change the host ports in the compose file, e.g. to 55051/55061/55071.

### Chaos tests (Docker)

`./mvnw verify -Pchaos` also starts a 3-node cluster in Docker containers (Testcontainers; Docker must be running) and, round by round, kills, pauses or cuts off the leader or a random node while concurrent clients write and read. Every round's client history must be linearizable, every acknowledged write must still be readable, and the nodes' Raft logs must end up identical. It prints how long writes were unavailable after each fault (0.2–1.1 s after a leader is killed; about 2.1 s, the client deadline, when it is paused or cut off). Details: [DESIGN §5.3](docs/DESIGN.md).

CI runs the suite once on every push and pull request (job `chaos`). For a longer run: Actions → CI → Run workflow, with `runs` set to how many times in a row.

### Benchmarks (Docker)

`./mvnw verify -Pbench -Dtest=LatenciesTest -Dsurefire.failIfNoSpecifiedTests=false` measures `Put` and `Get` throughput and latency for 1, 3 and 5 nodes, with group commit off and on, and the failover time of a 3-node cluster. It runs by hand, never on CI, and writes its results to `target/benchmarks/`. Method, results and caveats: [docs/BENCHMARKS.md](docs/BENCHMARKS.md). A 5-node cluster to try by hand: `docker compose -f docker-compose.cluster5.yml up --build`.

A walk-through of milestone 4 in Serbian: [docs/milestone-4-explained.sr.md](docs/milestone-4-explained.sr.md).

## Run on Kubernetes (kind)

[`deploy/k8s`](deploy/k8s) runs the 3-node cluster as a StatefulSet (one pod per Kubernetes node, a volume per pod, gRPC liveness and readiness probes, a PodDisruptionBudget, the "restricted" Pod Security Standard). [`deploy/kind/up.sh`](deploy/kind/up.sh) creates a local [kind](https://kind.sigs.k8s.io/) cluster (1 control plane, 3 workers), builds the image, loads it and waits until all pods are ready:

```bash
deploy/kind/up.sh
kubectl -n raftkv get pods -o wide          # raftkv-0, -1, -2, each on its own node

kubectl -n raftkv port-forward pod/raftkv-0 50051:50051 &
grpcurl -plaintext -d '{"key":"x","value":"MQ=="}' localhost:50051 raftkv.v1.KeyValue/Put
#   a follower answers FailedPrecondition with raftkv-leader-id: raftkv-N; ask raftkv-N instead

kind delete cluster --name raftkv           # remove everything
```

Pods are ready only while they belong to a quorum (they lead or know the leader of their term), so `kubectl -n raftkv rollout restart statefulset/raftkv` replaces one pod at a time and waits until each has rejoined. Details: [DESIGN §6](docs/DESIGN.md).

The Kubernetes test suite runs against that cluster: five rounds (the leader pod deleted, a random pod deleted, a rolling restart, the leader's node drained, all pods deleted at once), each with concurrent clients whose history must be linearizable, no acknowledged write lost and identical Raft logs at the end:

```bash
SNAPSHOT_THRESHOLD=50 deploy/kind/up.sh   # the suite needs a snapshot in every round
./mvnw verify -Pk8s -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false   # needs kubectl
```

Measured on kind (through `kubectl port-forward`): a deleted or drained leader costs 0.3–0.9 s without an acknowledged write, a whole rolling restart no more (it takes 13–18 s), and all pods deleted at once 4.5–6.6 s. In CI the `k8s` job creates the kind cluster and runs the suite; *Run workflow* with `k8s_runs` runs it several times in a row.

## Architecture

```
            ┌──────────────────── RaftKV node ─────────────────────┐
 client ──► │ KeyValueService (gRPC, validation, status codes)     │
   gRPC     │        │ propose                    ▲ readIndex      │
            │        ▼                            │                │
            │ RaftNode (one thread) ──commit──► KvStateMachine     │
            │   │  RaftLog (append + fsync)       (in-memory map)  │
            │   ▼                                                  │
            │ AppendEntries / RequestVote ◄──► other nodes (gRPC)  │
            └──────────────────────────────────────────────────────┘
```

| Package    | Responsibility |
|------------|----------------|
| `log`      | `Command`, `LogEntry`, and `RaftLog`: the durable, checksummed Raft log, with `truncateFrom` for conflicting suffixes. |
| `store`    | `KvStateMachine` (deterministic apply of entries, in order, exactly once) and `RaftKvStore` (writes through `propose`, reads through ReadIndex). |
| `raft`     | `RaftNode` (election, replication, commit, apply and ReadIndex, all on one thread), `VoteHandler` and `AppendEntriesHandler` (the receiver rules), `PersistentState` (durable term and vote), `Scheduler` (the Raft thread and clock), `ClusterConfig`. |
| `server`   | `KeyValueService`: gRPC endpoints, input limits, mapping failures to gRPC status codes. `RaftService` and `GrpcRaftTransport`: node-to-node RPCs. |

The full design, the Raft plan and the trade-offs are in **[docs/DESIGN.md](docs/DESIGN.md)**.

## Roadmap

| # | Milestone | Status |
|---|-----------|--------|
| 1 | Single-node store: gRPC API, write-ahead log, crash recovery, Docker, CI | ✅ Done |
| 2 | Leader election: terms, `RequestVote`, randomized election timeouts, persisted `currentTerm`/`votedFor`, PreVote, 3-node Docker cluster | ✅ Done |
| 3 | Log replication: `AppendEntries`, consistency check, commit index, follower redirects to leader, ReadIndex reads | ✅ Done |
| 4 | Fault-injection test suite: hostile simulated network (long delays, reordering, duplicates), linearizability checker, Docker chaos tests (kill, pause, partition) | ✅ Done |
| 5 | Kubernetes: StatefulSet with stable identities, persistent volumes, gRPC probes (readiness = member of a quorum), PodDisruptionBudget; tested on kind with pod deletion, rolling restart and node drain | ✅ Done |
| 6 | Snapshots and log compaction, InstallSnapshot, group commit; benchmarks (throughput and latency for 1/3/5 nodes, failover time) | ✅ Done |

Walk-throughs of each milestone in Serbian (what was built, how it works, what the tests prove and what they do not, interview questions): milestones [1](docs/milestone-1-explained.sr.md), [2](docs/milestone-2-explained.sr.md), [3](docs/milestone-3-explained.sr.md), [4](docs/milestone-4-explained.sr.md), [5](docs/milestone-5-explained.sr.md), [6](docs/milestone-6-explained.sr.md).

## License

[MIT](LICENSE)
