# Design

This document explains how mini-etcd works and *why* it is built this way: thread model,
on-disk formats, the correctness rules from the Raft paper and where each one is
enforced, and the crash-recovery story across the raft log and the LSM engine.

References: Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm*
(the Raft paper); Ongaro's thesis (PreVote §9.6, ReadIndex §6.4); LevelDB/RocksDB for
the LSM shape. All section numbers below (§) refer to the paper unless marked "thesis".

---

## 1. The big picture

One process per node. Three layers, strictly separated:

```
 gRPC edge          src/server/{node,grpc_transport}.cc, src/client/*
   ↕  plain structs (raft/messages.h) and a Transport interface
 consensus core     src/raft/{raft,raft_log}.cc          — no protobuf, no gRPC
   ↕  StateMachineHooks (apply / save_snapshot / load_snapshot / applied_index)
 state machine      src/server/kv_state_machine.cc
 storage engine     src/storage/*                        — no raft knowledge
```

The separation is not cosmetic. Because the core speaks plain structs through a
`Transport` interface, the entire consensus stack runs under an in-process chaos
transport in `tests/raft_test.cc`: deterministic partitions, dropped responses, leader
kills and disk-state restarts — the tests that actually matter for a consensus
implementation, with no network flakiness in the loop.

A write flows: client → `KV.Put` on any node → redirect to leader → `Propose` appends
to the raft log → replicators fan out AppendEntries → quorum of fsyncs → commit →
applier feeds a batch to the state machine → LSM WriteBatch → future resolves → client
gets OK. A linearizable read skips the log: ReadIndex barrier (one heartbeat round),
wait for apply to catch up, read the LSM.

---

## 2. Raft core

### 2.1 Thread model

All raft state sits behind one mutex `mu_`. Five kinds of threads touch it:

| thread | role |
|---|---|
| ticker (10ms) | election timeouts; leader CheckQuorum |
| persister | group-commits the volatile log tail to disk (leader path) |
| replicator ×(N−1) | one per peer: AppendEntries pipeline, heartbeats, snapshot transfer |
| applier | applies committed batches, resolves futures/barriers, triggers snapshots |
| RPC handlers | HandleRequestVote / HandleAppendEntries / HandleInstallSnapshot |

The discipline that makes this safe *and* fast: **no thread ever performs network I/O
or an fsync while holding `mu_`** (state is snapshotted under the lock, I/O happens
outside, results are re-validated under the lock — term, role, and a log generation
counter). The one deliberate exception is tiny hard-state writes (§2.3).

### 2.2 Elections

- Randomized timeouts in `[300ms, 600ms)` (§5.2); a follower that hears nothing
  campaigns.
- **PreVote first** (thesis §9.6): the candidate solicits votes at `term+1` *without*
  incrementing its own term. Only a majority of pre-votes triggers a real election.
  This is what keeps a node that sat behind a partition — timing out and "campaigning"
  in vain the whole time — from coming back with an inflated term and deposing a healthy
  leader.
- **Leader stickiness**: a node refuses a pre-vote if it heard from a live leader within
  the minimum election timeout — and refuses outright if it *is* the leader. The second
  clause matters: a leader has no incoming AppendEntries, so a "recent leader contact"
  check alone would let the leader itself grant pre-votes to a rejoining node (found by
  `raft_test` PreVotePreventsTermInflation, fixed in `HandleRequestVote`). Liveness is
  preserved because a genuinely stale leader demotes itself via CheckQuorum.
- **CheckQuorum**: a leader that hasn't heard successful responses from a majority
  within ~2 election timeouts steps down and fails its in-flight proposals with
  NOT_LEADER, rather than accepting writes that can never commit (and rather than
  holding read barriers hostage).
- Vote grant rules are the paper's: at most one vote per term, persisted **before** the
  response leaves (§5.2), and only for candidates whose log is at least as up-to-date
  (§5.4.1: compare last terms, then last indexes).
- On winning, the leader appends a **term-opening no-op**. Two reasons: (a) §5.4.2 —
  a leader may only count replicas for entries *of its own term*, so committing the
  no-op is what transitively commits any earlier-term tail (the figure-8 scenario);
  (b) it is the precondition for ReadIndex (§2.5).

### 2.3 Persistence and group commit

`currentTerm`/`votedFor` live in a 16-byte CRC'd file written with
write-temp → fsync → rename → fsync-dir, always **before** the RPC response that
depends on them. They change rarely (elections), so simplicity wins over batching.

The log is the hot path. On disk it is one append-only file of CRC-framed records —
`ENTRY(term, index, data)`, `TRUNC(index)`, `SNAP(index, term)` — replayed on startup;
a torn tail (crash mid-write) is detected by CRC/length and cut off. The in-memory
deque is authoritative between fsyncs:

- `Propose` appends **in memory only** and wakes the persister and replicators.
- The persister snapshots the volatile tail under `mu_` (`PreparePersist`), releases the
  lock, writes and fsyncs the whole batch (`CommitPersist`), re-locks, and advances
  commit. Everything proposed *during* one fsync rides the next one — group commit with
  no artificial latency. The leader's self-vote toward quorum is
  `min(durable_index, …)`: **it never counts an entry it hasn't fsynced.**
- Followers do the same two-phase persist inside `HandleAppendEntries` — the reply
  (which lets the leader count the follower toward commit) is only sent after the
  entries are durable. One fsync per AppendEntries batch.
- Concurrency subtlety: a persist in flight can race a log truncation (a new leader
  overwriting a conflicting suffix). The log keeps a **generation counter** bumped by
  every truncation/rewrite; `CommitPersist` re-checks it under the file lock and aborts
  rather than writing dead entries. Whichever order the file writes land in, replay is
  correct: stale entries written before the TRUNC record are dropped by it; a persist
  that loses the race writes nothing. The measured effect of moving fsync off `mu_`:
  the 5-node write path went from ~11K to ~70K writes/s in the dev container.

### 2.4 Replication and conflict repair

One replicator thread per peer keeps `next`/`match` (§5.3) and sends batched
AppendEntries (up to 512 entries / 1MB); an empty batch is the heartbeat. On success it
pipelines immediately if more entries exist. Responses carry
`match_index = prev + |entries|` so stale/reordered replies can never regress progress
(`match = max(match, …)`).

Conflict resolution uses **accelerated backtracking**: a follower that rejects reports
either "my log ends at X" (`conflict_index = X+1`) or "the term at prev is T and my
first index of T is F". The leader then skips to the end of its own run of T (or to F),
repairing a divergent follower in O(#terms) round trips instead of O(#entries).

The follower-side append loop enforces two rules interviewers love to poke at:

1. **Never truncate on a duplicate.** Entries already present with matching terms are
   skipped; truncation happens only at a *real* term conflict. A stale retransmission
   must not chop off entries a newer RPC appended (that could un-commit acknowledged
   data).
2. **Commit floor is `min(leaderCommit, index of last new entry)`** — not the local last
   index, which may contain an old, not-yet-repaired tail.

Truncation below `commit_` is impossible by Raft safety (committed entries are on every
future leader, §5.4.3); the code asserts it loudly instead of trusting silently.

### 2.5 Linearizable reads: ReadIndex

`ReadBarrier()` (thesis §6.4) implements linearizable reads with zero log writes:

1. Record `read_index = max(commit_, noop_index_)`. The floor at the term-opening no-op
   matters: until a leader has committed an entry *of its own term*, its `commit_` may
   not yet reflect entries the previous leader committed.
2. Confirm leadership with a **fresh quorum round**. Each AppendEntries send gets a
   monotonically increasing sequence number; a barrier registered with `seq = S` only
   counts acks for rounds sent with sequence > S. An ack for a heartbeat that was
   already in flight proves leadership *as of before the barrier* — not good enough.
3. When a quorum has acked a newer round **and** `applied_ ≥ read_index`, the barrier
   resolves and the server reads the LSM.

Why this is linearizable: any write acknowledged before the read started was committed
at some index ≤ read_index (the leader's commit index at barrier time on a
quorum-confirmed leader), and the read waits for apply to pass it. Followers never
serve linearizable reads — they redirect; `--serializable` is the documented opt-out
that reads local state.

Barriers are cheap: many concurrent reads share the same heartbeat round (the
replicators are just nudged to send immediately).

### 2.6 Snapshots and log compaction

- **Trigger**: the applier notices `log entries > snapshot_threshold` (default 50K).
- **Create**: quiesce applies for a moment, ask the state machine for a point-in-time
  image of everything ≤ `applied_`: the engine checkpoints (hardlinked SSTables + a
  manifest — no data copy), the checkpoint directory is packed into a single file, and
  only then does the raft log `CompactPrefix(idx, term)` — the file is rewritten as
  `SNAP(idx, term)` + remaining tail, so it never grows without bound. The pack file is
  kept: it is what lagging peers get.
- **Transfer**: when a follower's `next ≤ base_index`, its replicator streams the pack
  in 1MB chunks (`offset`/`done`, unary RPCs). The response carries `next_offset` so a
  dropped chunk resyncs instead of restarting.
- **Install** (follower): chunks accumulate in `incoming.snap`; on `done` the applier is
  quiesced, the whole LSM directory is swapped for the unpacked checkpoint, the raft log
  is `Reset(idx, term)` (the paper's "keep a matching suffix" optimization is skipped —
  the leader simply replays anything newer), `applied_ = idx`, and the pack is kept
  locally so this node can serve it if it later becomes leader. A snapshot older than
  the local `applied_` is swallowed without installing.
- The **session table and applied index live inside the engine**, so they travel with
  the snapshot automatically — a follower restored from a snapshot dedups client
  retries exactly like the leader that took it.

### 2.7 Client sessions: exactly-once application

A retried Put must not apply twice (put x=A, put x=B, then a *retry* of the first put
must not roll x back to A). Every client generates a random 64-bit `client_id` and
numbers its mutations with `seq`. The state machine keeps per-client
`(last_seq, last_result)` — written in the same atomic WriteBatch as the data, cached
in memory, persisted, and included in snapshots. A command with `seq ≤ last_seq`
returns the cached result without executing. `raft_test` ClientRetryIsDeduplicated
covers exactly the A/B/retry-A scenario; timeouts at the RPC layer are therefore safe
to retry blindly, which the client library does.

---

## 3. Storage engine (LSM tree)

### 3.1 Write path

```
WriteBatch ──► WAL append (CRC-framed, group commit) ──► memtable insert
                                        memtable full ──► immutable ──► flush to L0
```

- **Memtable**: an arena-backed skiplist (LevelDB-style). Insertions happen under the
  engine's write mutex; readers are lock-free — node pointers are published with
  release stores and read with acquire loads, and nodes are never freed while the
  memtable is referenced. Entries are internal keys: `user_key | seq(56 bits) | type`,
  ordered user-key-ascending then seq-*descending*, so the newest version of a key is
  the first hit.
- **WAL**: one file per memtable generation; records are `crc32c | len | payload` where
  the payload is a whole WriteBatch (`seq | count | ops…`). A crash can only tear the
  tail, which recovery detects (CRC/length) and drops. Deleted once its memtable is
  flushed.
- **Backpressure**: if both the active and immutable memtables are full, writers stall
  on a condition variable until the background flush catches up — the classic write
  stall, made explicit.

### 3.2 SSTables

```
[data blocks ~4KB]  [bloom filter]  [index: last_key+offset+size per block]  [footer]
```

Entries are internal keys, sorted; the index and filter are small and held in memory by
the reader; the footer carries offsets, entry count, an index CRC, and a magic. A point
lookup is: bloom check (10 bits/key ≈ 1% false positives) → binary search of the index
→ one `pread` of a single block. The newest version of a key cannot hide in a later
block than the first block whose `last_key ≥ (key, maxseq)` — versions of a key are
contiguous and the seek key sorts before all of them — so one block read suffices.

### 3.3 Levels, compaction, manifest

- L0 files may overlap (each is a flushed memtable); reads consult them newest-first.
  L1..L6 are sorted runs of non-overlapping files — at most one candidate file per
  level per lookup.
- **Triggers**: L0 compacts by file count (default 4); Ln compacts by total size with a
  10× budget per level, picking files round-robin (cursor) and merging with the
  overlapping files below.
- **Merge semantics**: newest version per user key wins; shadowed versions are dropped.
  A tombstone can only be dropped when no deeper level may still hold an older version
  of that key (otherwise deleted keys would resurrect) — checked by key-range overlap
  against all lower levels.
- **Manifest**: the full list of live files per level plus counters, rewritten on every
  version change and swapped in with write-temp → fsync → rename → fsync-dir. SSTables
  are fsynced *before* the manifest that references them, so a crash leaves at worst
  orphan files, which `Open()` garbage-collects. (LevelDB's incremental VersionEdit log
  is the right call at 100K files; at tens of files the full rewrite is simpler and
  equally safe.)
- **Concurrent reads**: every read grabs an immutable `ReadView` — shared_ptrs to both
  memtables and to open `Table` handles. Compaction publishes a new view, then unlinks
  replaced files immediately; POSIX keeps unlinked-but-open files readable, so in-flight
  readers finish on the old view and file space is reclaimed when the last reference
  drops. No reader-writer lock on the read path.
- **Checkpoint** (for raft snapshots): drain the memtable pipeline, then hardlink every
  live SSTable + write a manifest copy into the target directory. Cheap (metadata-only)
  and point-in-time consistent, because SSTables are immutable.

### 3.4 Range scans

`Range(start, end, limit)` builds a k-way merging iterator (binary-heap) over the
memtables and every live table, seeks all children to `(start, maxseq)`, and walks
forward deduplicating versions and skipping tombstones. This is what YCSB workload E
exercises.

---

## 4. One durability domain: how raft and the engine recover together

The subtle design decision, worth spelling out completely.

**The raft log is fsynced; the engine WAL is not** (`wal_sync = kNever` under raft).
Two fsyncs per write would double the most expensive cost in the system for no safety
gain — *if* recovery is set up so the raft log can always replay what the engine lost:

1. The applier writes each committed batch to the engine in one atomic WriteBatch that
   *includes* the key `s/applied = last_index_of_batch` (and any session updates).
2. On restart, the engine recovers from its SSTables + whatever WAL tail survived (data
   loss here is possible and fine). Whatever state it lands in is exactly described by
   its own `s/applied` — atomicity of the WriteBatch guarantees state and progress
   marker never diverge.
3. Raft starts with `applied_ = s/applied` and replays committed entries above it.
   Every acknowledged write was quorum-fsynced in raft logs, so it is replayable.

Two edge cases and why they hold:

- **Engine *ahead* of the raft log.** Commit can advance on follower quorums before the
  leader's own log fsync completes, so the applier can apply entries whose local log
  records die in a crash. Recovery then sees `applied > last_index`. Safe: the entries
  are committed (they live on a quorum), the leader-of-the-day resends them, the
  follower appends them at the same indexes, and the applier skips anything
  `≤ applied_`. Idempotence by index, not by hope.
- **Snapshot install crash windows.** The engine directory is swapped only after the
  full pack arrives and unpacks; the raft log `Reset` happens after the swap. A crash
  between the two leaves engine-applied = snapshot index with an older log — same
  "engine ahead" case as above.

Recovery matrix (what is lost at each crash point → what fixes it):

| crash during | lost | repaired by |
|---|---|---|
| WAL/memtable write, pre-fsync of raft log | the proposal (never acked) | client retry (dedup makes it exactly-once) |
| after quorum fsync, before apply | nothing (acked) | raft replay above `s/applied` |
| engine flush/compaction | nothing (manifest swap is atomic) | orphan-file GC at open |
| snapshot create | the pack file | rebuilt at next threshold crossing |
| snapshot install | incoming pack | leader resends from `next_offset`/scratch |

---

## 5. Performance notes

Measured in the dev container (ARM64 Linux, ~0.2ms fsync; see docs/BENCHMARKS.md):

- Engine alone: ~1.8M batched writes/s, ~800K single-put/s, ~795K random reads/s,
  ~5.4M absent-key reads/s (bloom).
- Full consensus path (propose→replicate→quorum fsync→commit→apply), in-proc transport:
  ~70K writes/s on 5 nodes, ~93K on 3 nodes with 128 closed-loop clients; ~94K with
  fsync off — i.e., the path is fsync-bound, as it should be.

Where the throughput comes from: group commit at all four stages (raft log batch fsync,
per-RPC follower fsync, applier batching into one WriteBatch, engine WAL batch append),
replication pipelining, and keeping fsync/network out of the big lock. Where the
latency goes: a client write costs ~2 sequential fsyncs (leader + quorum follower, in
parallel) plus an RTT; macOS note — `F_FULLFSYNC` (used deliberately for real
durability) is far slower than Linux `fdatasync`, so absolute macOS numbers dip while
relative shapes hold. `--no-raft-fsync` exists to measure the non-durability ceiling,
clearly labeled unsafe.

---

## 6. Simplifications I would defend, and what I would build next

Chosen simplifications (each with the "real system" counterpart):

- Full manifest rewrite per version change (LevelDB: VersionEdit log) — right trade at
  this file count.
- One background thread for flush+compaction (RocksDB: thread pools per role) — L0
  stalls are possible under sustained load; the write-stall path makes it visible.
- Snapshot creation pauses the applier while checkpoint+pack runs (etcd pauses less;
  RocksDB checkpoints are cheap enough that the pause is the pack, not the checkpoint).
- InstallSnapshot resets the whole follower log instead of keeping a matching suffix.
- Whole-file bloom instead of per-block; no block cache (the OS page cache carries it);
  no prefix compression in blocks.
- Static membership: no joint consensus (§6), no learners.

Next in line if this grew up: dynamic membership via joint consensus, leases for
leader-local reads (trading clock assumptions for the ReadIndex round), MVCC + watch to
become API-compatible with etcd's richer surface, multi-raft sharding, and moving the
gRPC services to the async/callback API for higher fan-in.
