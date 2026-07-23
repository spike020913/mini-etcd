#include "storage/db.h"

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <set>

#include "common/env.h"
#include "common/logging.h"

namespace minietcd {

// ---------------------------------------------------------------------------
// MergingIterator: k-way merge of internal iterators in internal-key order
// (user key ascending, sequence descending), used by compaction and Range.
// ---------------------------------------------------------------------------

namespace {

int CompareParsed(const ParsedEntry& a, const ParsedEntry& b) {
  int r = a.user_key.compare(b.user_key);
  if (r != 0) return r;
  if (a.seq > b.seq) return -1;
  if (a.seq < b.seq) return +1;
  return 0;
}

class MergingIterator : public InternalIterator {
 public:
  explicit MergingIterator(std::vector<std::unique_ptr<InternalIterator>> children)
      : children_(std::move(children)) {}

  bool Valid() const override { return !heap_.empty(); }

  void SeekToFirst() override {
    for (auto& c : children_) c->SeekToFirst();
    BuildHeap();
  }

  void Seek(std::string_view ikey) override {
    for (auto& c : children_) c->Seek(ikey);
    BuildHeap();
  }

  void Next() override {
    size_t top = heap_.front();
    std::pop_heap(heap_.begin(), heap_.end(), cmp_);
    heap_.pop_back();
    children_[top]->Next();
    if (children_[top]->Valid()) {
      heap_.push_back(top);
      std::push_heap(heap_.begin(), heap_.end(), cmp_);
    }
  }

  const ParsedEntry& entry() const override { return children_[heap_.front()]->entry(); }

 private:
  void BuildHeap() {
    heap_.clear();
    for (size_t i = 0; i < children_.size(); i++)
      if (children_[i]->Valid()) heap_.push_back(i);
    std::make_heap(heap_.begin(), heap_.end(), cmp_);
  }

  struct Cmp {
    std::vector<std::unique_ptr<InternalIterator>>* ch;
    // std heap is a max-heap; invert to get the smallest entry on top.
    bool operator()(size_t a, size_t b) const {
      return CompareParsed((*ch)[a]->entry(), (*ch)[b]->entry()) > 0;
    }
  };

  std::vector<std::unique_ptr<InternalIterator>> children_;
  std::vector<size_t> heap_;
  Cmp cmp_{&children_};
};

bool RangesOverlap(const std::string& amin, const std::string& amax, const std::string& bmin,
                   const std::string& bmax) {
  return !(amax < bmin || bmax < amin);
}

}  // namespace

// ---------------------------------------------------------------------------
// Open / recovery
// ---------------------------------------------------------------------------

std::string DB::TablePath(uint64_t number) const {
  char buf[64];
  snprintf(buf, sizeof(buf), "/%06" PRIu64 ".sst", number);
  return dir_ + buf;
}

std::string DB::WalPath(uint64_t number) const {
  char buf[64];
  snprintf(buf, sizeof(buf), "/wal-%06" PRIu64 ".log", number);
  return dir_ + buf;
}

Status DB::Open(const std::string& dir, const DBOptions& opts, std::unique_ptr<DB>* out) {
  std::unique_ptr<DB> db(new DB(dir, opts));
  Status s = db->Recover();
  if (!s.ok()) return s;
  db->bg_thread_ = std::thread([d = db.get()] { d->BackgroundWork(); });
  *out = std::move(db);
  return Status::OK();
}

DB::~DB() {
  {
    std::lock_guard<std::mutex> l(mu_);
    shutting_down_ = true;
    bg_cv_.notify_all();
  }
  if (bg_thread_.joinable()) bg_thread_.join();
}

Status DB::Recover() {
  Status s = env::CreateDirs(dir_);
  if (!s.ok()) return s;

  s = LoadManifest(dir_, &meta_);
  if (s.IsNotFound()) {
    meta_ = ManifestData();
    s = Status::OK();
  }
  if (!s.ok()) return s;
  seq_ = meta_.last_sequence;

  // Open live tables; collect referenced numbers for orphan GC.
  std::set<uint64_t> live;
  for (int level = 0; level < kNumLevels; level++) {
    for (const auto& f : meta_.levels[level]) {
      LevelFile lf;
      lf.meta = f;
      s = Table::Open(TablePath(f.number), {opts_.block_size, opts_.bloom_bits_per_key},
                      &lf.table);
      if (!s.ok()) return s;
      level_files_[level].push_back(std::move(lf));
      live.insert(f.number);
    }
  }

  // Scan the directory: GC orphan SSTables (crash between file creation and
  // manifest publish), collect WAL files for replay.
  std::vector<std::string> names;
  s = env::ListDir(dir_, &names);
  if (!s.ok()) return s;
  std::vector<uint64_t> wal_numbers;
  for (const auto& n : names) {
    uint64_t num;
    if (sscanf(n.c_str(), "%" PRIu64 ".sst", &num) == 1) {
      if (live.count(num) == 0) {
        MLOG_WARN("gc orphan sstable %s", n.c_str());
        env::RemoveFile(dir_ + "/" + n);
      }
    } else if (sscanf(n.c_str(), "wal-%" PRIu64 ".log", &num) == 1) {
      wal_numbers.push_back(num);
    }
  }
  std::sort(wal_numbers.begin(), wal_numbers.end());

  // Replay WALs in order; skip records whose sequence is already covered by
  // flushed SSTables (<= manifest last_sequence).
  mem_ = std::make_shared<MemTable>();
  for (uint64_t num : wal_numbers) {
    s = ReplayWal(num, WalPath(num));
    if (!s.ok()) return s;
    mem_wals_.push_back(num);
    if (meta_.next_file_number <= num) meta_.next_file_number = num + 1;
  }

  // Fresh WAL tail for new writes.
  uint64_t wal_num = meta_.next_file_number++;
  s = WalWriter::Open(WalPath(wal_num), &wal_);
  if (!s.ok()) return s;
  mem_wals_.push_back(wal_num);

  RebuildViewLocked();
  MLOG_INFO("db %s recovered: seq=%" PRIu64 " files=%" PRIu64 " wal_replayed=%zu", dir_.c_str(),
            seq_, meta_.TotalFiles(), wal_numbers.size());
  return Status::OK();
}

Status DB::ReplayWal(uint64_t number, const std::string& path) {
  std::vector<std::string> records;
  Status s = WalReader::ReadAll(path, &records);
  if (!s.ok()) return s;
  for (auto& rec : records) {
    WriteBatch batch = WriteBatch::FromRep(std::move(rec));
    if (batch.Count() == 0) continue;
    if (batch.MaxSequence() <= meta_.last_sequence) continue;  // already in SSTs
    s = batch.ForEach([&](SequenceNumber seq, ValueType type, std::string_view k,
                          std::string_view v) {
      if (seq <= meta_.last_sequence) return;
      mem_->Add(seq, type, k, v);
      if (seq > seq_) seq_ = seq;
    });
    if (!s.ok()) return s;
  }
  return Status::OK();
}

void DB::RebuildViewLocked() {
  auto v = std::make_shared<ReadView>();
  v->mem = mem_;
  v->imm = imm_;
  for (int i = 0; i < kNumLevels; i++) v->levels[i] = level_files_[i];
  view_ = std::move(v);
}

// ---------------------------------------------------------------------------
// Write path
// ---------------------------------------------------------------------------

Status DB::Write(WriteBatch* batch) {
  if (batch->Count() == 0) return Status::OK();
  std::unique_lock<std::mutex> lk(mu_);
  if (!bg_error_.ok()) return bg_error_;

  // Backpressure: if both memtables are full we stall the writer until the
  // background flush catches up ("write stall").
  while (mem_->ApproximateMemoryUsage() >= opts_.memtable_bytes) {
    if (imm_ != nullptr) {
      done_cv_.wait(lk);
      if (!bg_error_.ok()) return bg_error_;
    } else {
      Status s = RotateMemTableLocked();
      if (!s.ok()) return s;
    }
  }

  batch->SetSequence(seq_ + 1);
  seq_ += batch->Count();

  // WAL first, then memtable. Callers serialize on mu_, so each AddRecord is
  // an implicit group commit of one batch (the raft applier batches many
  // commands per WriteBatch).
  Status s = wal_->AddRecord(batch->rep());
  if (s.ok() && opts_.wal_sync == DBOptions::WalSync::kEveryWrite) s = wal_->Sync();
  if (!s.ok()) return s;

  return batch->ForEach([&](SequenceNumber seq, ValueType type, std::string_view k,
                            std::string_view v) { mem_->Add(seq, type, k, v); });
}

Status DB::Put(std::string_view key, std::string_view value) {
  WriteBatch b;
  b.Put(key, value);
  return Write(&b);
}

Status DB::Delete(std::string_view key) {
  WriteBatch b;
  b.Delete(key);
  return Write(&b);
}

Status DB::RotateMemTableLocked() {
  imm_ = mem_;
  imm_wals_ = mem_wals_;
  imm_max_seq_ = seq_;

  mem_ = std::make_shared<MemTable>();
  uint64_t wal_num = meta_.next_file_number++;
  std::unique_ptr<WalWriter> w;
  Status s = WalWriter::Open(WalPath(wal_num), &w);
  if (!s.ok()) return s;
  wal_ = std::move(w);
  mem_wals_ = {wal_num};

  RebuildViewLocked();
  bg_cv_.notify_all();
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Read path
// ---------------------------------------------------------------------------

Status DB::Get(std::string_view key, std::string* value) {
  std::shared_ptr<const ReadView> v;
  {
    std::lock_guard<std::mutex> l(mu_);
    v = view_;
  }

  bool is_deleted = false;
  if (v->mem->Get(key, value, &is_deleted) || (v->imm && v->imm->Get(key, value, &is_deleted))) {
    return is_deleted ? Status::NotFound() : Status::OK();
  }

  // L0 files may overlap; consult newest-first (higher file number = newer).
  const auto& l0 = v->levels[0];
  for (auto it = l0.rbegin(); it != l0.rend(); ++it) {
    if (key < it->meta.min_ukey || key > it->meta.max_ukey) continue;
    if (it->table->Get(key, value, &is_deleted))
      return is_deleted ? Status::NotFound() : Status::OK();
  }

  // Deeper levels are sorted runs: at most one candidate file per level.
  for (int level = 1; level < kNumLevels; level++) {
    const auto& files = v->levels[level];
    auto it = std::lower_bound(files.begin(), files.end(), key,
                               [](const LevelFile& f, std::string_view k) {
                                 return std::string_view(f.meta.max_ukey) < k;
                               });
    if (it == files.end() || key < it->meta.min_ukey) continue;
    if (it->table->Get(key, value, &is_deleted))
      return is_deleted ? Status::NotFound() : Status::OK();
  }
  return Status::NotFound();
}

Status DB::Range(std::string_view start, std::string_view end, size_t limit,
                 std::vector<std::pair<std::string, std::string>>* out, bool* more) {
  out->clear();
  *more = false;
  std::shared_ptr<const ReadView> v;
  {
    std::lock_guard<std::mutex> l(mu_);
    v = view_;
  }

  std::vector<std::unique_ptr<InternalIterator>> children;
  children.push_back(v->mem->NewIterator());
  if (v->imm) children.push_back(v->imm->NewIterator());
  for (int level = 0; level < kNumLevels; level++)
    for (const auto& lf : v->levels[level]) children.push_back(lf.table->NewIterator());

  MergingIterator merged(std::move(children));
  std::string seek;
  AppendInternalKey(&seek, start, kMaxSequenceNumber, kTypeValue);
  merged.Seek(seek);

  std::string last_user;
  bool have_last = false;
  while (merged.Valid()) {
    const ParsedEntry& e = merged.entry();
    if (!end.empty() && e.user_key >= end) break;
    if (have_last && e.user_key == last_user) {
      merged.Next();  // older version, shadowed
      continue;
    }
    last_user.assign(e.user_key);
    have_last = true;
    if (e.type != kTypeDeletion) {
      if (limit != 0 && out->size() == limit) {
        *more = true;
        break;
      }
      out->emplace_back(std::string(e.user_key), std::string(e.value));
    }
    merged.Next();
  }
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Background: flush + compaction
// ---------------------------------------------------------------------------

void DB::BackgroundWork() {
  std::unique_lock<std::mutex> lk(mu_);
  while (!shutting_down_) {
    if (!bg_error_.ok()) {
      done_cv_.notify_all();
      bg_cv_.wait(lk);
      continue;
    }
    if (imm_ != nullptr) {
      Status s = FlushImmLocked(lk);
      if (!s.ok()) {
        MLOG_ERROR("flush failed: %s", s.ToString().c_str());
        bg_error_ = s;
      }
      done_cv_.notify_all();
      continue;
    }

    int level;
    std::vector<FileMeta> inputs, overlaps;
    if (manual_compact_all_) {
      // Merge everything downward until only the bottom level has files.
      int src = -1;
      for (int i = 0; i < kNumLevels - 1; i++) {
        if (!level_files_[i].empty()) {
          src = i;
          break;
        }
      }
      if (src < 0) {
        manual_compact_all_ = false;
        done_cv_.notify_all();
        continue;
      }
      for (const auto& lf : level_files_[src]) inputs.push_back(lf.meta);
      for (const auto& lf : level_files_[src + 1]) overlaps.push_back(lf.meta);
      Status s = RunCompaction(src, std::move(inputs), std::move(overlaps), lk);
      if (!s.ok()) bg_error_ = s;
      continue;
    }

    if (PickCompaction(&level, &inputs, &overlaps)) {
      Status s = RunCompaction(level, std::move(inputs), std::move(overlaps), lk);
      if (!s.ok()) {
        MLOG_ERROR("compaction failed: %s", s.ToString().c_str());
        bg_error_ = s;
      }
      continue;
    }

    bg_cv_.wait(lk);
  }
}

Status DB::FlushImmLocked(std::unique_lock<std::mutex>& lk) {
  auto imm = imm_;
  auto wals = imm_wals_;
  SequenceNumber max_seq = imm_max_seq_;
  uint64_t number = meta_.next_file_number++;

  lk.unlock();  // build the table without blocking writers/readers

  LevelFile lf;
  Status s;
  if (imm->entries() > 0) {
    TableBuilder b(TablePath(number), {opts_.block_size, opts_.bloom_bits_per_key});
    auto it = imm->NewIterator();
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const ParsedEntry& e = it->entry();
      b.Add(e.user_key, e.seq, e.type, e.value);
    }
    s = b.Finish();
    if (s.ok()) {
      lf.meta.number = number;
      lf.meta.file_size = b.FileSize();
      lf.meta.entries = b.NumEntries();
      lf.meta.min_ukey = b.min_user_key();
      lf.meta.max_ukey = b.max_user_key();
      s = Table::Open(TablePath(number), {opts_.block_size, opts_.bloom_bits_per_key}, &lf.table);
    }
    if (!s.ok()) {
      lk.lock();
      return s;
    }
  }

  lk.lock();
  if (lf.table) {
    meta_.levels[0].push_back(lf.meta);
    level_files_[0].push_back(lf);
  }
  if (max_seq > meta_.last_sequence) meta_.last_sequence = max_seq;
  s = SaveManifest(dir_, meta_);
  if (!s.ok()) return s;

  imm_ = nullptr;
  imm_wals_.clear();
  for (uint64_t w : wals) env::RemoveFile(WalPath(w));
  RebuildViewLocked();
  MLOG_DEBUG("flushed memtable -> %06" PRIu64 ".sst (%" PRIu64 " entries)", number,
             lf.meta.entries);
  return Status::OK();
}

bool DB::PickCompaction(int* level, std::vector<FileMeta>* inputs,
                        std::vector<FileMeta>* overlaps) {
  auto collect_overlaps = [&](int out_level, const std::string& min_k, const std::string& max_k) {
    for (const auto& lf : level_files_[out_level]) {
      if (RangesOverlap(min_k, max_k, lf.meta.min_ukey, lf.meta.max_ukey))
        overlaps->push_back(lf.meta);
    }
  };

  // L0 -> L1: triggered by file count (L0 files overlap; each adds a read).
  if (level_files_[0].size() >= static_cast<size_t>(opts_.l0_compaction_trigger)) {
    *level = 0;
    std::string min_k, max_k;
    for (const auto& lf : level_files_[0]) {
      inputs->push_back(lf.meta);
      if (min_k.empty() || lf.meta.min_ukey < min_k) min_k = lf.meta.min_ukey;
      if (max_k.empty() || lf.meta.max_ukey > max_k) max_k = lf.meta.max_ukey;
    }
    collect_overlaps(1, min_k, max_k);
    return true;
  }

  // Ln -> Ln+1: triggered by level size budget, 10x per level.
  for (int l = 1; l < kNumLevels - 1; l++) {
    uint64_t total = 0;
    for (const auto& lf : level_files_[l]) total += lf.meta.file_size;
    uint64_t budget = opts_.base_level_bytes;
    for (int i = 1; i < l; i++) budget *= 10;
    if (total <= budget || level_files_[l].empty()) continue;

    *level = l;
    size_t idx = compact_cursor_[l] % level_files_[l].size();
    compact_cursor_[l]++;
    const FileMeta& f = level_files_[l][idx].meta;
    inputs->push_back(f);
    collect_overlaps(l + 1, f.min_ukey, f.max_ukey);
    return true;
  }
  return false;
}

bool DB::AnyOverlapBelow(int level, const std::string& min_ukey,
                         const std::string& max_ukey) const {
  for (int l = level + 1; l < kNumLevels; l++) {
    for (const auto& lf : level_files_[l]) {
      if (RangesOverlap(min_ukey, max_ukey, lf.meta.min_ukey, lf.meta.max_ukey)) return true;
    }
  }
  return false;
}

Status DB::BuildTableFromIter(InternalIterator* it, int out_level, bool drop_tombstones,
                              std::vector<LevelFile>* outputs) {
  std::unique_ptr<TableBuilder> builder;
  uint64_t number = 0;
  std::string last_user;
  bool have_last = false;

  auto finish_current = [&]() -> Status {
    if (!builder) return Status::OK();
    Status s = builder->Finish();
    if (!s.ok()) return s;
    LevelFile lf;
    lf.meta.number = number;
    lf.meta.file_size = builder->FileSize();
    lf.meta.entries = builder->NumEntries();
    lf.meta.min_ukey = builder->min_user_key();
    lf.meta.max_ukey = builder->max_user_key();
    s = Table::Open(TablePath(number), {opts_.block_size, opts_.bloom_bits_per_key}, &lf.table);
    if (!s.ok()) return s;
    outputs->push_back(std::move(lf));
    builder.reset();
    return Status::OK();
  };

  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    const ParsedEntry& e = it->entry();
    // Keep only the newest version of each user key. Readers pin old tables
    // via their ReadView, so dropping shadowed versions here is safe.
    if (have_last && e.user_key == last_user) continue;
    last_user.assign(e.user_key);
    have_last = true;
    // A tombstone can be dropped only if no deeper level may still hold an
    // older version it needs to shadow.
    if (e.type == kTypeDeletion && drop_tombstones) continue;

    if (!builder) {
      {
        std::lock_guard<std::mutex> l(mu_);
        number = meta_.next_file_number++;
      }
      builder = std::make_unique<TableBuilder>(TablePath(number),
                                               TableOptions{opts_.block_size,
                                                            opts_.bloom_bits_per_key});
    }
    builder->Add(e.user_key, e.seq, e.type, e.value);
    if (builder->FileSize() >= opts_.target_file_bytes) {
      Status s = finish_current();
      if (!s.ok()) return s;
    }
  }
  return finish_current();
}

Status DB::RunCompaction(int level, std::vector<FileMeta> inputs, std::vector<FileMeta> overlaps,
                         std::unique_lock<std::mutex>& lk) {
  const int out_level = level + 1;

  // Resolve open table handles + compute key span.
  auto find_table = [&](uint64_t number) -> std::shared_ptr<Table> {
    for (int l = 0; l < kNumLevels; l++)
      for (const auto& lf : level_files_[l])
        if (lf.meta.number == number) return lf.table;
    return nullptr;
  };
  std::vector<std::unique_ptr<InternalIterator>> children;
  std::string min_k, max_k;
  auto add_input = [&](const FileMeta& f) {
    auto t = find_table(f.number);
    if (t) children.push_back(t->NewIterator());
    if (min_k.empty() || f.min_ukey < min_k) min_k = f.min_ukey;
    if (max_k.empty() || f.max_ukey > max_k) max_k = f.max_ukey;
  };
  for (const auto& f : inputs) add_input(f);
  for (const auto& f : overlaps) add_input(f);
  const bool drop_tombstones = !AnyOverlapBelow(out_level, min_k, max_k);

  lk.unlock();  // the merge itself runs without the lock

  MergingIterator merged(std::move(children));
  std::vector<LevelFile> outputs;
  Status s = BuildTableFromIter(&merged, out_level, drop_tombstones, &outputs);

  lk.lock();
  if (!s.ok()) return s;

  // Publish: swap metadata, persist manifest, then delete replaced files.
  auto remove_from = [&](int l, const std::vector<FileMeta>& victims) {
    auto is_victim = [&](uint64_t number) {
      for (const auto& v : victims)
        if (v.number == number) return true;
      return false;
    };
    auto& metas = meta_.levels[l];
    metas.erase(std::remove_if(metas.begin(), metas.end(),
                               [&](const FileMeta& f) { return is_victim(f.number); }),
                metas.end());
    auto& lfs = level_files_[l];
    lfs.erase(std::remove_if(lfs.begin(), lfs.end(),
                             [&](const LevelFile& f) { return is_victim(f.meta.number); }),
              lfs.end());
  };
  remove_from(level, inputs);
  remove_from(out_level, overlaps);

  for (auto& lf : outputs) {
    meta_.levels[out_level].push_back(lf.meta);
    level_files_[out_level].push_back(lf);
  }
  auto by_min = [](const LevelFile& a, const LevelFile& b) {
    return a.meta.min_ukey < b.meta.min_ukey;
  };
  std::sort(level_files_[out_level].begin(), level_files_[out_level].end(), by_min);
  std::sort(meta_.levels[out_level].begin(), meta_.levels[out_level].end(),
            [](const FileMeta& a, const FileMeta& b) { return a.min_ukey < b.min_ukey; });

  s = SaveManifest(dir_, meta_);
  if (!s.ok()) return s;

  // Unlink replaced files; in-flight readers keep them alive via open fds.
  for (const auto& f : inputs) env::RemoveFile(TablePath(f.number));
  for (const auto& f : overlaps) env::RemoveFile(TablePath(f.number));

  RebuildViewLocked();
  MLOG_DEBUG("compacted L%d (%zu files) + L%d (%zu files) -> %zu outputs", level, inputs.size(),
             out_level, overlaps.size(), outputs.size());
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Maintenance: Flush / CompactAll / Checkpoint / stats
// ---------------------------------------------------------------------------

Status DB::Flush() {
  std::unique_lock<std::mutex> lk(mu_);
  if (mem_->entries() > 0 && imm_ == nullptr) {
    Status s = RotateMemTableLocked();
    if (!s.ok()) return s;
  } else if (mem_->entries() > 0 && imm_ != nullptr) {
    // Wait for the current flush, then rotate ours in.
    while (imm_ != nullptr && bg_error_.ok()) done_cv_.wait(lk);
    if (!bg_error_.ok()) return bg_error_;
    Status s = RotateMemTableLocked();
    if (!s.ok()) return s;
  }
  while (imm_ != nullptr && bg_error_.ok()) done_cv_.wait(lk);
  return bg_error_;
}

Status DB::CompactAll() {
  Status s = Flush();
  if (!s.ok()) return s;
  std::unique_lock<std::mutex> lk(mu_);
  manual_compact_all_ = true;
  bg_cv_.notify_all();
  while (manual_compact_all_ && bg_error_.ok()) done_cv_.wait(lk);
  return bg_error_;
}

Status DB::Checkpoint(const std::string& dest_dir) {
  std::unique_lock<std::mutex> lk(mu_);
  // Drain the memtable pipeline so every entry lives in an SSTable.
  if (mem_->entries() > 0 && imm_ == nullptr) {
    Status s = RotateMemTableLocked();
    if (!s.ok()) return s;
  }
  while ((imm_ != nullptr || mem_->entries() > 0) && bg_error_.ok()) {
    if (imm_ == nullptr && mem_->entries() > 0) {
      Status s = RotateMemTableLocked();
      if (!s.ok()) return s;
    }
    done_cv_.wait(lk);
  }
  if (!bg_error_.ok()) return bg_error_;

  // Hardlink every live table + a manifest snapshot into dest_dir. Done under
  // the lock so compaction cannot unlink files mid-copy; link(2) is cheap.
  Status s = env::CreateDirs(dest_dir);
  if (!s.ok()) return s;
  ManifestData snap = meta_;
  snap.last_sequence = seq_;
  for (int level = 0; level < kNumLevels; level++) {
    for (const auto& f : snap.levels[level]) {
      char name[64];
      snprintf(name, sizeof(name), "/%06" PRIu64 ".sst", f.number);
      s = env::LinkOrCopy(TablePath(f.number), dest_dir + name);
      if (!s.ok()) return s;
    }
  }
  s = SaveManifest(dest_dir, snap);
  if (!s.ok()) return s;
  return env::FsyncDir(dest_dir);
}

std::string DB::StatsString() const {
  std::lock_guard<std::mutex> l(mu_);
  char buf[512];
  std::string out;
  snprintf(buf, sizeof(buf), "seq=%" PRIu64 " mem=%zuKB imm=%s", seq_,
           mem_ ? mem_->ApproximateMemoryUsage() / 1024 : 0, imm_ ? "yes" : "no");
  out = buf;
  for (int l = 0; l < kNumLevels; l++) {
    if (level_files_[l].empty()) continue;
    uint64_t bytes = 0;
    for (const auto& lf : level_files_[l]) bytes += lf.meta.file_size;
    snprintf(buf, sizeof(buf), " | L%d: %zu files %.1fMB", l, level_files_[l].size(),
             bytes / (1024.0 * 1024.0));
    out += buf;
  }
  return out;
}

uint64_t DB::ApproxEntries() const {
  std::lock_guard<std::mutex> l(mu_);
  uint64_t n = mem_ ? mem_->entries() : 0;
  if (imm_) n += imm_->entries();
  for (int l = 0; l < kNumLevels; l++)
    for (const auto& lf : level_files_[l]) n += lf.meta.entries;
  return n;
}

}  // namespace minietcd
