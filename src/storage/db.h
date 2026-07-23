#pragma once

// The LSM-tree storage engine.
//
// Write path:  WriteBatch -> WAL append (group commit) -> memtable insert.
// Flush:       full memtable -> immutable -> background flush to an L0 file.
// Compaction:  L0 (overlapping files, triggered by file count) merges into
//              L1; L1..L6 are sorted runs of non-overlapping files with
//              exponentially growing size budgets (10x per level).
// Read path:   memtable -> immutable -> L0 newest-first -> binary search in
//              one candidate file per deeper level, bloom filters first.
//
// Concurrency: one writer at a time (callers serialize on the write mutex —
// the raft applier is effectively the single writer), one background thread
// doing flush + compaction, any number of concurrent readers via an
// atomically swapped, immutable ReadView (shared_ptrs keep memtables and
// table handles alive; POSIX keeps unlinked-but-open files readable).

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/status.h"
#include "storage/manifest.h"
#include "storage/memtable.h"
#include "storage/sstable.h"
#include "storage/wal.h"

namespace minietcd {

struct DBOptions {
  size_t memtable_bytes = 8 << 20;      // rotate memtable beyond this
  int l0_compaction_trigger = 4;        // #L0 files that triggers compaction
  uint64_t base_level_bytes = 32 << 20; // L1 budget; L(n+1) = 10 * L(n)
  uint64_t target_file_bytes = 4 << 20; // compaction output split size
  size_t block_size = 4096;
  int bloom_bits_per_key = 10;

  // WAL fsync policy. Under raft the engine WAL runs kNever: the raft log is
  // fsynced and is the durability source of truth (recovery replays raft
  // entries above the engine's persisted applied_index). Standalone use
  // should pick kEveryWrite.
  enum class WalSync { kNever, kEveryWrite };
  WalSync wal_sync = WalSync::kNever;
};

class DB {
 public:
  static Status Open(const std::string& dir, const DBOptions& opts, std::unique_ptr<DB>* out);
  ~DB();

  // Atomically applies the batch. Assigns sequence numbers.
  Status Write(WriteBatch* batch);
  Status Put(std::string_view key, std::string_view value);
  Status Delete(std::string_view key);

  Status Get(std::string_view key, std::string* value);  // NotFound if absent

  // Merged scan over [start, end); end empty = unbounded. Newest version
  // wins; tombstones hide older versions.
  Status Range(std::string_view start, std::string_view end, size_t limit,
               std::vector<std::pair<std::string, std::string>>* out, bool* more);

  // Point-in-time copy of the whole engine into dest_dir (flushes memtables,
  // then hardlinks SSTables + writes a manifest). Used for raft snapshots.
  Status Checkpoint(const std::string& dest_dir);

  // Blocks until the memtable pipeline is drained to SSTables.
  Status Flush();

  // Merge everything down to the bottom level (tests / offline maintenance).
  Status CompactAll();

  std::string StatsString() const;
  uint64_t ApproxEntries() const;

 private:
  struct LevelFile {
    FileMeta meta;
    std::shared_ptr<Table> table;
  };
  // Immutable snapshot of everything a read needs.
  struct ReadView {
    std::shared_ptr<MemTable> mem, imm;  // imm may be null
    std::vector<LevelFile> levels[kNumLevels];
  };

  DB(std::string dir, DBOptions opts) : dir_(std::move(dir)), opts_(opts) {}

  Status Recover();
  Status ReplayWal(uint64_t number, const std::string& path);
  void RebuildViewLocked();
  Status RotateMemTableLocked();  // mem_ -> imm_, fresh WAL
  void BackgroundWork();
  Status FlushImmLocked(std::unique_lock<std::mutex>& lk);
  bool PickCompaction(int* level, std::vector<FileMeta>* inputs,
                      std::vector<FileMeta>* overlaps);  // under mu_
  Status RunCompaction(int level, std::vector<FileMeta> inputs, std::vector<FileMeta> overlaps,
                       std::unique_lock<std::mutex>& lk);
  Status BuildTableFromIter(InternalIterator* it, int out_level, bool drop_tombstones,
                            std::vector<LevelFile>* outputs);
  bool AnyOverlapBelow(int level, const std::string& min_ukey, const std::string& max_ukey) const;
  std::string TablePath(uint64_t number) const;
  std::string WalPath(uint64_t number) const;

  const std::string dir_;
  const DBOptions opts_;

  mutable std::mutex mu_;
  std::condition_variable bg_cv_;     // wakes the background thread
  std::condition_variable done_cv_;   // flush/compaction completion
  std::shared_ptr<MemTable> mem_, imm_;
  std::unique_ptr<WalWriter> wal_;
  std::vector<uint64_t> mem_wals_, imm_wals_;  // WAL files backing each
  SequenceNumber seq_ = 0;                     // last assigned sequence
  SequenceNumber imm_max_seq_ = 0;
  ManifestData meta_;                          // guarded by mu_
  std::vector<LevelFile> level_files_[kNumLevels];  // meta_ + open handles
  size_t compact_cursor_[kNumLevels] = {};     // round-robin file pick
  std::shared_ptr<const ReadView> view_;       // lock-free-ish read snapshot
  bool manual_compact_all_ = false;
  Status bg_error_;

  std::thread bg_thread_;
  bool shutting_down_ = false;
};

}  // namespace minietcd
