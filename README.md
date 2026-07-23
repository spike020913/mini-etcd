# mini-etcd

A distributed key-value store in C++ with **Raft consensus built from scratch** — leader
election, log replication, and snapshots — serving **linearizable** reads and writes over
**gRPC** on a 5-node cluster with automatic failover. Storage is a from-scratch
**LSM-tree engine** (WAL, memtables, SSTable compaction, bloom filters).

No consensus or storage libraries: the only dependency is gRPC/protobuf, and it is
confined to the RPC edge — the consensus core and storage engine are dependency-free and
tested with deterministic in-process fault injection (partitions, leader kills, crash
recovery, snapshot catch-up).

```
            ┌───────────────────────────── node ─────────────────────────────┐
 client ──► │ KV gRPC (:6001)                    Raft gRPC (:7001) ◄──peers──┤
            │   │ Put/Delete ─► Propose ─► Raft core ─► AppendEntries fan-out│
            │   │ Get/Range ──► ReadIndex barrier ─┐                         │
            │   ▼                                  ▼                         │
            │ session dedup ◄── apply loop ◄── commit (quorum, group fsync)  │
            │      │                                                         │
            │      ▼                                                         │
            │ LSM engine: WAL ─► memtable ─► L0..L6 SSTables (bloom+compact) │
            └────────────────────────────────────────────────────────────────┘
```

## Feature map

| Claim | Where it lives |
|---|---|
| Leader election (randomized timeouts, PreVote, CheckQuorum) | `src/raft/raft.cc` — `TickerLoop`, `StartCampaignLocked`, `HandleRequestVote` |
| Log replication + accelerated conflict backtracking | `src/raft/raft.cc` — `ReplicatorLoop`, `HandleAppendEntries` |
| Group-commit raft log (fsync off the hot lock) | `src/raft/raft_log.cc` — `PreparePersist` / `CommitPersist` |
| Snapshots: create, chunked transfer, install, log compaction | `src/raft/raft.cc` — `MaybeSnapshotLocked`, `SendSnapshotLocked`, `HandleInstallSnapshot` |
| Linearizable reads (ReadIndex) | `src/raft/raft.cc` — `ReadBarrier`, `CheckBarriersLocked` |
| Exactly-once client retries (sessions) | `src/server/kv_state_machine.cc` — `ApplyBatch` |
| WAL with CRC framing + torn-tail recovery | `src/storage/wal.cc` |
| Skiplist memtable (lock-free readers) | `src/storage/skiplist.h`, `src/storage/memtable.cc` |
| SSTables: blocks, index, bloom filter | `src/storage/sstable.cc`, `src/storage/bloom.cc` |
| Leveled compaction, tombstone GC, write stalls | `src/storage/db.cc` — `PickCompaction`, `RunCompaction` |
| Crash recovery (manifest, WAL replay, raft log replay) | `src/storage/db.cc` — `Recover`; `docs/DESIGN.md` |
| YCSB workloads A–F + zipfian | `bench/ycsb_bench.cc` |

## Build

Requires a C++17 compiler and CMake ≥ 3.16. gRPC + protobuf are needed for the server /
CLI / network bench (without them, the build produces the core library and the
storage/raft test suites only, which is how the consensus core is CI-tested).

```bash
# macOS
brew install cmake grpc protobuf pkg-config

# Ubuntu / Debian
sudo apt install cmake g++ pkg-config libgrpc++-dev libprotobuf-dev \
                 protobuf-compiler protobuf-compiler-grpc

git clone https://github.com/spike020913/mini-etcd.git && cd mini-etcd
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

Binaries land in `build/`: `mini-etcd` (server), `mini-etcd-cli`, `mini-etcd-bench`
(YCSB), `engine-bench`, `raft-bench`, plus the test runners.

## Run the tests

```bash
cd build && ctest --output-on-failure
```

- `storage_test` — WAL torn-tail recovery, SSTable roundtrip, compaction + tombstones,
  engine crash recovery, checkpoints.
- `raft_test` — full nodes (real disk, real state machines) on an in-process chaos
  network: single-leader election, replication, leader-crash failover, a partitioned
  leader stepping down (CheckQuorum) and rolling back uncommitted entries, PreVote term
  stability, snapshot catch-up of a lagging follower, client-retry dedup, linearizable
  read barriers, full-cluster restart.
- `e2e_test` — the same stories over real gRPC servers and a real redirecting client.

## Run a 5-node cluster

```bash
./scripts/start_cluster.sh 5     # nodes on 127.0.0.1:6001..6005 (clients) / 7001..7005 (raft)

alias mec='./build/mini-etcd-cli --endpoints 127.0.0.1:6001,127.0.0.1:6002,127.0.0.1:6003,127.0.0.1:6004,127.0.0.1:6005'

mec put hello world      # OK        (replicated write: commit + apply)
mec get hello            # world     (linearizable read via ReadIndex)
mec range h i            # hello: world
mec status
# 127.0.0.1:6001    id=1 follower  term=1 leader=3 commit=4 applied=4 last=4 snap=0
# 127.0.0.1:6002    id=2 follower  term=1 leader=3 ...
# 127.0.0.1:6003    id=3 leader    term=1 leader=3 ...
# ...
```

Requests can go to **any** node: followers answer `NOT_LEADER` with a leader hint and
the client follows it. `get --serializable` reads locally on whatever node answers
(possibly stale); the default read is linearizable.

### Failover demo

```bash
mec status | grep leader           # say node 3 is leader
kill -9 $(cat data/n3.pid)         # crash it, no warning
mec put still alive                # OK  — a new leader is elected in ~300–600ms
mec get hello                      # world — nothing acknowledged is lost
./scripts/start_cluster.sh 5       # restart node 3: it rejoins and catches up
mec status                         # node 3 back as follower, same applied index
```

Automated version, killing the leader over and over while verifying every acknowledged
write survives:

```bash
python3 scripts/chaos_failover.py --rounds 5 --keys-per-round 30
# ...
# PASS: all 155 acknowledged writes survived 5 leader kills. zero data loss.
```

## Benchmarks

Reference numbers from this repo's dev container (ARM64 Linux, container fs,
~0.2 ms fsync; 100-byte values). Methodology, YCSB workload definitions, and the
go-ycsb commands for comparing against etcd and Redis are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md). Run these on your own hardware — absolute
numbers travel poorly, shapes less so.

| What | Command | Result |
|---|---|---|
| LSM engine, batched writes | `./build/engine-bench --n 1000000` | ~1.8M writes/s |
| LSM engine, single-key writes | (same run) | ~820K writes/s |
| LSM engine, random reads | (same run) | ~795K reads/s |
| LSM engine, absent-key reads (bloom) | (same run) | ~5.4M reads/s |
| Raft path, 5 nodes, fsync on quorum, 128 clients | `./build/raft-bench --nodes 5 --clients 128` | ~70K writes/s |
| Raft path, 3 nodes, fsync on quorum, 128 clients | `./build/raft-bench --nodes 3 --clients 128` | ~93K writes/s |

`raft-bench` runs the real consensus pipeline (propose → replicate → fsync on quorum →
commit → apply to the LSM) with an in-process transport; `mini-etcd-bench` adds gRPC and
implements the YCSB core workloads against a live cluster:

```bash
./build/mini-etcd-bench --endpoints 127.0.0.1:6001,127.0.0.1:6002,127.0.0.1:6003 \
    --workload load --recordcount 100000 --threads 32
./build/mini-etcd-bench --endpoints ... --workload a --operationcount 100000 --threads 32
# finished 100000 ops in ...s -> ... ops/s
#   read    n=50127   p50=...us p95=...us p99=...us ...
#   update  n=49873   p50=...us p95=...us p99=...us ...
```

## Design

The full write-up is in [docs/DESIGN.md](docs/DESIGN.md) — data formats, thread model,
recovery matrix, and the reasoning behind each decision. Highlights:

- **Group commit everywhere.** Proposals are appended in memory and a persister thread
  fsyncs the accumulated tail in one batch — the leader only counts itself toward the
  commit quorum up to its fsynced index. Disk writes happen off the raft mutex (a
  generation counter aborts persists that race a log truncation), so an fsync never
  blocks proposal ingestion. Same batching on followers (one fsync per AppendEntries),
  in the engine WAL, and in the applier (one `WriteBatch` per committed batch).
- **Linearizable reads without log writes (ReadIndex).** A read barrier captures
  `read_index`, confirms leadership with a fresh quorum round (acks are only counted
  for rounds *started after* the barrier), waits until `applied ≥ read_index`, then
  reads the LSM. A new leader must first commit its term-opening no-op (§5.4.2) —
  `read_index` is floored at that no-op.
- **One fsync domain, not two.** The raft log is the durability source of truth; the
  engine's own WAL runs without fsync. The applied index and the client-session table
  ride in the *same atomic WriteBatch* as the data, so after a crash the engine recovers
  to some prefix and raft replays exactly the entries above it. Re-applies are
  impossible by construction, not by luck.
- **Exactly-once client retries.** Every client carries a random 64-bit id and a
  sequence number per mutation; the state machine keeps a session table (persisted,
  snapshotted) and returns the cached result for duplicate `(client_id, seq)` — a Put
  retried after a timeout can't apply twice.
- **PreVote + leader stickiness + CheckQuorum.** A rejoining node cannot inflate the
  term and depose a healthy leader; a leader cut off from the majority steps down on its
  own and fails in-flight proposals instead of hanging.
- **LSM reads that don't collapse under compaction.** Readers grab an immutable
  `ReadView` (shared_ptr-pinned memtables + open SSTable handles); compaction unlinks
  replaced files immediately and POSIX keeps them readable until the last reader drops.
  Bloom filters (10 bits/key) gate every SSTable probe; deeper levels are sorted runs
  needing at most one file probe each.

## Repository layout

```
proto/            kv.proto (client API), raft.proto (peer RPC)
src/common/       coding, crc32c, arena, fs helpers, dirpack (snapshot packing)
src/storage/      skiplist, memtable, WAL+WriteBatch, SSTable, manifest, LSM engine
src/raft/         messages, transport iface, persistent log, consensus core
src/server/       command codec, state machine, gRPC transport/services, node, main
src/client/       redirecting client library + CLI
bench/            ycsb_bench (network), raft-bench, engine-bench
tests/            storage_test, raft_test (chaos), e2e_test (gRPC)
scripts/          start/stop_cluster.sh, chaos_failover.py
docs/             DESIGN.md, BENCHMARKS.md
```

## Limitations (deliberate scope cuts)

Static membership (no joint-consensus reconfiguration), a single raft group (no
sharding), no TLS/auth, no MVCC/watch/lease APIs, and a single background
flush+compaction thread. Snapshot creation briefly pauses the apply loop while the
checkpoint is packed. These are the next things I would build; none of them changes the
core replication or storage design.
