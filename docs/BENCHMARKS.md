# Benchmarks

Three layers of measurement, each isolating one part of the stack:

| tool | what it measures | network | consensus | disk |
|---|---|---|---|---|
| `engine-bench` | LSM engine alone | – | – | ✓ |
| `raft-bench` | full consensus path, in-process transport | – | ✓ | ✓ |
| `mini-etcd-bench` | end-to-end YCSB against a live cluster | ✓ | ✓ | ✓ |

Numbers below are from the dev container this repo was built in (ARM64 Linux,
container filesystem, fsync ≈ 0.2 ms, 100-byte values). Treat them as *shapes*, not
absolutes — rerun on your hardware with the exact commands given. On macOS the raft
log uses `F_FULLFSYNC` (real durability through the drive cache), which is much slower
than Linux `fdatasync`; expect lower absolute write numbers there and use
`--no-raft-fsync` only to measure the non-durability ceiling.

## 1. Engine microbenchmark

```bash
./build/engine-bench --n 1000000 --value-bytes 100 --batch 100
```

```
fillseq-batch100     1840897 writes/s  (1000000 x 100B values)
overwrite-single      816970 writes/s  (100000 ops)
readrandom            795452 reads/s   (100000 ops, 100000 found)
readmissing          5446524 reads/s   (100000 ops)
stats: seq=1100000 mem=3855KB imm=no | L0: 3 files 20.8MB | L1: 8 files 30.9MB | L2: 20 files 79.9MB
```

Notes: `fillseq-batch100` is the shape of the raft applier's writes (one WriteBatch per
committed batch). `readmissing` shows the bloom filters short-circuiting ~99% of disk
probes. WAL fsync is off here (the raft log owns durability; use `--wal-sync always`
to measure the standalone-engine durable configuration).

## 2. Consensus-path benchmark

Real raft (elections, replication, quorum fsync, snapshots) + real LSM state machines,
in-process transport, closed-loop clients (each keeps one proposal in flight):

```bash
./build/raft-bench --nodes 5 --ops 300000 --clients 64
./build/raft-bench --nodes 5 --ops 300000 --clients 128
./build/raft-bench --nodes 3 --ops 300000 --clients 128
./build/raft-bench --nodes 5 --ops 300000 --clients 64 --no-fsync   # ceiling, unsafe
```

| nodes | clients | fsync | result |
|---|---|---|---|
| 5 | 64 | on | ~53K writes/s |
| 5 | 128 | on | ~70K writes/s |
| 3 | 128 | on | ~93K writes/s |
| 5 | 64 | off | ~94K writes/s |

The gap between fsync on/off shows the path is fsync-bound; throughput under fsync
comes from group commit (batch size grows with concurrency — visible in the 64 → 128
client jump). Before disk writes were moved off the raft mutex this measured ~11K/s at
the same settings; the delta is documented in docs/DESIGN.md §2.3.

## 3. End-to-end YCSB

`mini-etcd-bench` implements the YCSB core workloads natively (zipfian theta 0.99,
"latest" distribution for D, scan lengths uniform 1–100 for E):

| workload | mix |
|---|---|
| load | 100% insert (recordcount keys) |
| a | 50% read / 50% update |
| b | 95% read / 5% update |
| c | 100% read |
| d | 95% read-latest / 5% insert |
| e | 95% scan / 5% insert |
| f | 50% read / 50% read-modify-write |

```bash
./scripts/start_cluster.sh 5
EP=127.0.0.1:6001,127.0.0.1:6002,127.0.0.1:6003,127.0.0.1:6004,127.0.0.1:6005

./build/mini-etcd-bench --endpoints $EP --workload load --recordcount 100000 --threads 32
for w in a b c d e f; do
  ./build/mini-etcd-bench --endpoints $EP --workload $w --operationcount 100000 --threads 32
done
```

Output per run: total throughput plus per-op-type latency percentiles
(p50/p90/p95/p99/p99.9/max). Reads are linearizable by default (ReadIndex round per
read — same default as etcd); add `--serializable` to measure local stale reads.

## 4. Comparing against etcd and Redis

Use [go-ycsb](https://github.com/pingcap/go-ycsb), which has native etcd and Redis
backends and the same core workloads. To keep the comparison honest, pin the record
shape to what mini-etcd-bench uses — a single 100-byte field:

```bash
# etcd (3-node cluster, then):
go-ycsb load etcd -P workloads/workloada -p etcd.endpoints="127.0.0.1:2379" \
    -p recordcount=100000 -p fieldcount=1 -p fieldlength=100
go-ycsb run etcd -P workloads/workloada -p etcd.endpoints="127.0.0.1:2379" \
    -p operationcount=100000 -p fieldcount=1 -p fieldlength=100 -p threadcount=32

# redis:
go-ycsb load redis -P workloads/workloada -p redis.addr="127.0.0.1:6379" \
    -p recordcount=100000 -p fieldcount=1 -p fieldlength=100
go-ycsb run redis  -P workloads/workloada -p redis.addr="127.0.0.1:6379" \
    -p operationcount=100000 -p fieldcount=1 -p fieldlength=100 -p threadcount=32
```

Read the numbers with the durability/consistency models in mind, or the comparison is
meaningless:

- **etcd** fsyncs its WAL on every commit and serves linearizable reads by default —
  the same contract as mini-etcd with default flags. This is the apples-to-apples
  column. Expect etcd to win on read fan-out (mature gRPC pipeline) and mini-etcd to be
  competitive on batched writes.
- **Redis** is single-node, in-memory, `appendfsync everysec` by default — it neither
  replicates synchronously nor fsyncs per write nor offers linearizable semantics
  across failover. It is the "what does the consensus + durability tax cost"
  baseline, not a peer. For a stricter Redis config use `appendonly yes` +
  `appendfsync always`.
- Compare mini-etcd's `--serializable` runs against Redis reads, and default
  (linearizable) runs against etcd.

## 5. Tuning knobs that matter

| knob | effect |
|---|---|
| client concurrency (`--threads` / `--clients`) | group-commit batch size scales with it; throughput rises until fsync bandwidth saturates |
| `--value-bytes` | shifts the bottleneck from fsync count toward write bandwidth |
| `--memtable-mb` (server) | bigger = fewer flushes/compactions, more WAL replay on crash |
| `--snapshot-entries` (server) | lower = smaller raft log + faster follower catch-up, more checkpoint work |
| `--wal-sync always` (server) | second fsync domain; only sensible without raft (standalone engine) |
| `--no-raft-fsync` (server/bench) | removes durability. Benchmarks only; the flag warns loudly |
