# RaftKV benchmarks

Measured with the repo's own tool, `BenchmarkIT` (milestone 6, step 5), against real clusters in
Docker. Every number below is copied from a run whose raw output is in [`benchmarks/`](benchmarks/).

**Read these as relative numbers.** They measure one desktop running Docker Desktop on Windows,
where every `fsync` goes through the WSL 2 virtual machine's disk and all nodes share one CPU.
They show what group commit, cluster size and failover cost *relative to each other* on the same
machine. They are not what RaftKV would do on separate servers.

## Setup

| | |
|---|---|
| Machine | Intel Core i5-9500 (6 cores, 3.0 GHz), 7.8 GB RAM, SK hynix BC501 NVMe SSD, Windows 11 Pro |
| Docker | Docker Desktop, engine 28.2.2, WSL 2 VM with 6 CPUs and 2.8 GB of memory (kernel 6.6.87.1) |
| Nodes | One container per node (`eclipse-temurin:21-jre`, the shaded `target/raftkv.jar`), data in the container's file system, default settings: snapshots every 10 000 entries, 150–300 ms election timeouts, 50 ms heartbeats |
| Clients | In the Maven JVM on the host, through Docker's published ports: 16 closed-loop clients (each sends its next request as soon as the previous one is answered), following the leader named by a follower's `FAILED_PRECONDITION` |
| Load | `Put` of 100-byte values over 1 000 keys per client; then `Get` (linearizable, ReadIndex) of the same keys. 5 s warm-up, then 20 s measured; only operations that start in the measured 20 s count |
| Clusters | 1, 3 and 5 nodes, each with group commit off (`RAFTKV_GROUP_COMMIT=false`) and on; a fresh cluster for each |
| Failover | 3 nodes, group commit on: `docker kill` the leader (SIGKILL), then time until a surviving node acknowledges a `Put`. The client tries the survivors in turn with 300 ms deadlines. The killed node is restarted and the cluster settles before the next round. 20 rounds |

Run it with:

```
./mvnw verify -Pbench -Dtest=LatenciesTest -Dsurefire.failIfNoSpecifiedTests=false
```

The `-Dtest` part skips the 18-minute unit and simulation suite. The run takes about 8 minutes;
results go to `target/benchmarks/`. Settings are system properties: `bench.nodes` (`1,3,5`),
`bench.clients` (16), `bench.warmupSeconds` (5), `bench.seconds` (20), `bench.failovers` (20).

## Results

From run 3 ([`benchmarks/run-3.md`](benchmarks/run-3.md)), the last complete run:

| Operation | Nodes | Group commit | Clients | Ops/s | p50 ms | p99 ms | max ms | Failed | New leaders |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| Put | 1 | off | 16 | 158 | 99.5 | 129.1 | 145.5 | 0 | 0 |
| Get | 1 | off | 16 | 9824 | 1.5 | 4.2 | 23.4 | 0 | 0 |
| Put | 1 | on | 16 | 1243 | 12.3 | 22.9 | 42.8 | 0 | 0 |
| Get | 1 | on | 16 | 9569 | 1.5 | 4.7 | 26.4 | 0 | 0 |
| Put | 3 | off | 16 | 65 | 233.1 | 543.2 | 636.9 | 0 | 0 |
| Get | 3 | off | 16 | 4444 | 3.1 | 11.3 | 59.9 | 0 | 0 |
| Put | 3 | on | 16 | 251 | 57.8 | 136.5 | 245.2 | 0 | 0 |
| Get | 3 | on | 16 | 4881 | 3.0 | 8.2 | 49.1 | 0 | 0 |
| Put | 5 | off | 16 | 59 | 260.1 | 457.1 | 529.1 | 0 | 0 |
| Get | 5 | off | 16 | 3116 | 4.7 | 13.2 | 32.7 | 0 | 0 |
| Put | 5 | on | 16 | 233 | 61.0 | 140.8 | 179.0 | 0 | 0 |
| Get | 5 | on | 16 | 3146 | 4.6 | 12.8 | 35.6 | 0 | 0 |

Failover, 20 rounds:

| Runs | min ms | median ms | p90 ms | max ms |
|---:|---:|---:|---:|---:|
| 20 | 449 | 511 | 621 | 681 |

## Repeatability

The whole benchmark was run three times in a row, plus a fourth run that the machine stopped
part-way because it ran low on memory. A fifth run, as a check, came hours later, after the Docker
chaos and Kubernetes suites. `Put` throughput, in operations per second, group commit off / on:

| Nodes | Run 1 | Run 2 | Run 3 | Run 4 (partial) | Run 5 |
|---:|---:|---:|---:|---:|---:|
| 1 | 125 / 1272 | 152 / 1227 | 158 / 1243 | 163 / 1274 | 160 / 1286 |
| 3 | 41 / 203 | 67 / 252 | 65 / 251 | 65 / 328 | 69 / 277 |
| 5 | 55 / 224 | 32 / 169 | 59 / 233 | 59 / – | 62 / 291 |

Failover median: 518, 551, 511 and 504 ms in runs 1, 2, 3 and 5.

The gain from group commit holds in every run: 8–10× on one node, 4–5× on three and five. The
absolute numbers move by up to about 30% between runs 3, 4 and 5. Runs 1 and 2 had configurations
much slower than that: 41 `Put`/s on 3 nodes in run 1 and 32 on 5 nodes in run 2 (group commit off),
about 60% and half of what the later runs gave. Both had failed operations (below). `Get` throughput varies the most: 2 281 to 5 228/s
on 3 nodes with group commit off. These runs were made one after another on a desktop that was
doing other things, which explains part of the spread.

**Failed operations in runs 1 and 2.** Run 1 had 64 failed `Put`s on 3 nodes with group commit
off and 63 with it on. Run 2 had 32 on 5 nodes with it off. A failed operation is one whose
`LeaderClient` exhausted three rounds over all nodes with 2 s deadlines. Those runs did not yet
record why an operation failed or whether a new leader was elected. The tool was then extended to
record both (`Failed` by kind, `New leaders`). Runs 3, 4 and 5 had no failed operation and no new
leader in any configuration, so the cause was not observed. The most likely cause is a leader
change under load. These failures are reported here rather than dropped. Each one is a write that was never
acknowledged, which a client must expect. The chaos suites check that such writes never break
linearizability.

**Slow first failover.** The first round took 3 088 ms in run 2, 3 229 ms in run 5 and 2 563 ms in a
short trial run. In runs 1 and 3 it took 629 and 621 ms. Every other round took 415–709 ms. Only the
first round of a run is affected: it is the first time the client and the surviving nodes deal with
a dead peer. The cause was not investigated further. The table above (run 3) has no such outlier.

## What the numbers say

- **Group commit is the large win for writes.** It gives about **8×** on one node (158 → 1 243
  `Put`/s, median latency 100 → 12 ms) and about **4×** on three and five nodes (65 → 251, 59 → 233).
  Without it, the leader's Raft thread does one `fsync` per write. On this machine an `fsync`
  costs about 6 ms (16 clients at 158 writes/s on one node), so writes queue behind each other.
  With it, the writes that arrive during one `fsync` share the next one.
- **Replication costs most of the rest.** On 3 nodes a write also waits for a follower to receive
  it, `fsync` it and answer. That adds a network round trip and a second `fsync` to every batch,
  and three JVMs share the VM's 6 CPUs. Five nodes cost about the same as three: a majority is
  3 of 5, and the leader waits for the fastest two followers.
- **Reads do not touch the disk.** One node serves about 9 500–10 000 linearizable `Get`/s. On 3
  and 5 nodes each read waits for an `AppendEntries` round to a majority (ReadIndex), which brings it to
  about 4 400–4 900 and 3 100/s. Group commit does not change reads. The differences between its
  rows are within the run-to-run spread.
- **Failover takes about half a second.** The median is 511 ms and the worst of 20 rounds is
  681 ms. This includes the followers noticing the dead leader (no heartbeat for one election
  timeout, 150–300 ms), a PreVote round and a vote round, the new leader committing its NOOP, and
  the client finding it.

## Possible improvements (not done)

- Batch ReadIndex confirmations: one `AppendEntries` round for all the reads waiting at that
  moment, instead of one round per read.
- Pipeline `AppendEntries`: the leader already sends a new batch without waiting for the previous
  answer, but each request starts at the last acknowledged entry, so it repeats the entries still
  in flight. Moving `nextIndex` forward on send would send each entry once.
- Measure on Linux with the nodes on separate machines, to get absolute numbers.
