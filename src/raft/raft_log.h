#pragma once

// Persistent raft log + in-memory cache of the un-compacted suffix.
//
// The log file (<dir>/raft-log) is a sequence of CRC-framed records:
//     ENTRY <term, index, data>      an appended entry
//     TRUNC <index>                  suffix [index, ...] was discarded
//                                    (follower resolving a log conflict)
//     SNAP  <index, term>            log compacted through <index>; a
//                                    snapshot covers everything before it
// Replaying the records reconstructs exactly the in-memory state, so a crash
// at any point is recoverable. The file is rewritten (dropping dead records)
// after each snapshot-triggered compaction.
//
// Durability contract (see docs/DESIGN.md):
//   - AppendVolatile() only touches memory.
//   - PreparePersist()/CommitPersist() write + fsync the volatile tail
//     WITHOUT holding the raft mutex, so an fsync never blocks proposal
//     ingestion or replication — this is what makes group commit actually
//     group: everything proposed during one fsync rides the next one.
//     A follower persists before answering AppendEntries; the leader's
//     persister thread group-commits proposals and only then counts itself
//     toward the commit quorum.
//
// Concurrency: the in-memory deque is guarded by the caller's (raft's)
// mutex. The file is guarded by an internal mutex, and a generation counter
// (bumped by truncations/rewrites) lets an in-flight persist detect that its
// snapshot went stale and abort instead of writing dead entries.

#include <atomic>
#include <deque>
#include <mutex>
#include <string>
#include <vector>

#include "common/status.h"
#include "raft/messages.h"

namespace minietcd {
namespace raft {

class RaftLog {
 public:
  // fsync=false is for benchmarks on slow disks; production keeps it on.
  Status Open(const std::string& dir, bool fsync);

  uint64_t base_index() const { return base_index_; }  // covered by snapshot
  uint64_t base_term() const { return base_term_; }
  uint64_t last_index() const { return base_index_ + entries_.size(); }
  uint64_t last_term() const;
  uint64_t durable_index() const { return durable_index_.load(std::memory_order_acquire); }
  size_t entry_count() const { return entries_.size(); }

  // Valid for base_index() (returns base_term) .. last_index().
  uint64_t TermAt(uint64_t index) const;
  bool Has(uint64_t index) const { return index > base_index_ && index <= last_index(); }
  const LogEntry& At(uint64_t index) const;

  // Entries [from, from+max_count) capped at max_bytes (at least one entry).
  void Slice(uint64_t from, size_t max_count, size_t max_bytes,
             std::vector<LogEntry>* out) const;

  // First index of `term` in the cached suffix (0 if absent) — used for
  // accelerated conflict resolution.
  uint64_t FirstIndexOfTerm(uint64_t term) const;
  uint64_t LastIndexOfTerm(uint64_t term) const;

  void AppendVolatile(std::vector<LogEntry> entries);  // in-memory only

  // Two-phase persist. Prepare (raft mutex held) snapshots the volatile
  // tail; Commit (raft mutex NOT held) writes and fsyncs it. Commit returns
  // the durable index it reached: `upto` normally, or less if a concurrent
  // truncation invalidated the batch (callers must then not ack).
  struct PersistBatch {
    std::vector<LogEntry> entries;  // (first .. upto]
    uint64_t first = 0;             // durable index at prepare time
    uint64_t upto = 0;
    uint64_t gen = 0;
  };
  void PreparePersist(PersistBatch* batch) const;
  Status CommitPersist(const PersistBatch& batch, uint64_t* durable_out);

  // Discard [from_index, last]; durably records the truncation.
  Status TruncateSuffix(uint64_t from_index);

  // Log compaction after a snapshot at (index, term): drop the prefix and
  // rewrite the file so it does not grow without bound.
  Status CompactPrefix(uint64_t index, uint64_t term);

  // Wipe everything and restart from a snapshot point (InstallSnapshot).
  Status Reset(uint64_t index, uint64_t term);

 private:
  Status ReplayFile();
  Status AppendRecord(uint8_t type, const std::string& payload, bool sync);  // file_mu_ held
  Status RewriteFile();
  Status SyncFile();
  const LogEntry& EntryRef(uint64_t index) const { return entries_[index - base_index_ - 1]; }
  static void FrameEntry(const LogEntry& e, std::string* buf);

  std::string dir_, path_;
  bool fsync_ = true;
  int fd_ = -1;

  uint64_t base_index_ = 0, base_term_ = 0;
  std::deque<LogEntry> entries_;  // (base_index, last_index]

  mutable std::mutex file_mu_;              // serializes all file writes
  std::atomic<uint64_t> gen_{0};            // bumped by truncate/rewrite
  std::atomic<uint64_t> durable_index_{0};  // highest index persisted+fsynced
};

// Persistent (currentTerm, votedFor): must hit disk before any RPC response
// that reflects them (election safety across restarts).
struct HardState {
  uint64_t term = 0;
  uint32_t voted_for = 0;  // 0 = none
};
Status SaveHardState(const std::string& dir, const HardState& hs);
Status LoadHardState(const std::string& dir, HardState* hs);  // NotFound if fresh

}  // namespace raft
}  // namespace minietcd
