#include "raft/raft_log.h"

#include <fcntl.h>
#include <unistd.h>

#include <cassert>

#include "common/coding.h"
#include "common/crc32c.h"
#include "common/env.h"
#include "common/logging.h"

namespace minietcd {
namespace raft {

namespace {
constexpr uint8_t kRecEntry = 1;
constexpr uint8_t kRecTrunc = 2;
constexpr uint8_t kRecSnap = 3;
}  // namespace

Status RaftLog::Open(const std::string& dir, bool fsync) {
  dir_ = dir;
  path_ = dir + "/raft-log";
  fsync_ = fsync;
  Status s = env::CreateDirs(dir);
  if (!s.ok()) return s;
  s = ReplayFile();
  if (!s.ok()) return s;
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd_ < 0) return env::IOErr("open raft-log");
  return Status::OK();
}

Status RaftLog::ReplayFile() {
  entries_.clear();
  base_index_ = base_term_ = 0;
  if (!env::FileExists(path_)) {
    durable_index_ = 0;
    return Status::OK();
  }
  std::string data;
  Status s = env::ReadFileToString(path_, &data);
  if (!s.ok()) return s;

  size_t pos = 0;
  while (pos + 8 <= data.size()) {
    uint32_t crc = crc32c::Unmask(DecodeFixed32(data.data() + pos));
    uint32_t len = DecodeFixed32(data.data() + pos + 4);
    if (pos + 8 + len > data.size()) break;                          // torn tail
    const char* payload = data.data() + pos + 8;
    if (crc32c::Value(payload, len) != crc || len == 0) break;       // torn tail

    std::string_view in(payload, len);
    uint8_t type = static_cast<uint8_t>(in[0]);
    in.remove_prefix(1);
    if (type == kRecEntry) {
      LogEntry e;
      std::string_view d;
      if (!GetVarint64(&in, &e.term) || !GetVarint64(&in, &e.index) ||
          !GetLengthPrefixed(&in, &d))
        return Status::Corruption("bad raft-log entry record");
      e.data.assign(d);
      // Normal case: contiguous append. An overwrite implies a truncation;
      // handle it defensively even without an explicit TRUNC record.
      while (!entries_.empty() && entries_.back().index >= e.index) entries_.pop_back();
      if (e.index != last_index() + 1)
        return Status::Corruption("raft-log gap at index " + std::to_string(e.index));
      entries_.push_back(std::move(e));
    } else if (type == kRecTrunc) {
      uint64_t idx;
      if (!GetVarint64(&in, &idx)) return Status::Corruption("bad raft-log trunc record");
      while (!entries_.empty() && entries_.back().index >= idx) entries_.pop_back();
    } else if (type == kRecSnap) {
      uint64_t idx, term;
      if (!GetVarint64(&in, &idx) || !GetVarint64(&in, &term))
        return Status::Corruption("bad raft-log snap record");
      base_index_ = idx;
      base_term_ = term;
      while (!entries_.empty() && entries_.front().index <= idx) entries_.pop_front();
      assert(entries_.empty() || entries_.front().index == idx + 1);
    } else {
      return Status::Corruption("unknown raft-log record type");
    }
    pos += 8 + len;
  }

  if (pos != data.size()) {
    MLOG_WARN("raft-log: dropping %zu torn trailing bytes", data.size() - pos);
    if (::truncate(path_.c_str(), pos) != 0) return env::IOErr("truncate raft-log");
  }
  durable_index_.store(last_index(), std::memory_order_release);
  return Status::OK();
}

uint64_t RaftLog::last_term() const {
  return entries_.empty() ? base_term_ : entries_.back().term;
}

uint64_t RaftLog::TermAt(uint64_t index) const {
  if (index == base_index_) return base_term_;
  assert(Has(index));
  return EntryRef(index).term;
}

const LogEntry& RaftLog::At(uint64_t index) const {
  assert(Has(index));
  return EntryRef(index);
}

void RaftLog::Slice(uint64_t from, size_t max_count, size_t max_bytes,
                    std::vector<LogEntry>* out) const {
  out->clear();
  size_t bytes = 0;
  for (uint64_t i = from; i <= last_index() && out->size() < max_count; i++) {
    const LogEntry& e = EntryRef(i);
    if (!out->empty() && bytes + e.ByteSize() > max_bytes) break;
    bytes += e.ByteSize();
    out->push_back(e);
  }
}

uint64_t RaftLog::FirstIndexOfTerm(uint64_t term) const {
  for (const auto& e : entries_)
    if (e.term == term) return e.index;
  return 0;
}

uint64_t RaftLog::LastIndexOfTerm(uint64_t term) const {
  for (auto it = entries_.rbegin(); it != entries_.rend(); ++it)
    if (it->term == term) return it->index;
  return 0;
}

void RaftLog::AppendVolatile(std::vector<LogEntry> entries) {
  for (auto& e : entries) {
    assert(e.index == last_index() + 1);
    entries_.push_back(std::move(e));
  }
}

Status RaftLog::SyncFile() {
  if (!fsync_) return Status::OK();
#if defined(__APPLE__)
  if (::fcntl(fd_, F_FULLFSYNC) != 0 && ::fsync(fd_) != 0) return env::IOErr("raft-log fsync");
#else
  if (::fdatasync(fd_) != 0) return env::IOErr("raft-log fsync");
#endif
  return Status::OK();
}

void RaftLog::FrameEntry(const LogEntry& e, std::string* buf) {
  std::string payload;
  payload.push_back(static_cast<char>(kRecEntry));
  PutVarint64(&payload, e.term);
  PutVarint64(&payload, e.index);
  PutLengthPrefixed(&payload, e.data);
  PutFixed32(buf, crc32c::Mask(crc32c::Value(payload.data(), payload.size())));
  PutFixed32(buf, static_cast<uint32_t>(payload.size()));
  buf->append(payload);
}

// REQUIRES: file_mu_ held.
Status RaftLog::AppendRecord(uint8_t type, const std::string& payload, bool sync) {
  std::string full;
  full.push_back(static_cast<char>(type));
  full.append(payload);
  std::string frame;
  PutFixed32(&frame, crc32c::Mask(crc32c::Value(full.data(), full.size())));
  PutFixed32(&frame, static_cast<uint32_t>(full.size()));
  frame.append(full);
  const char* p = frame.data();
  size_t left = frame.size();
  while (left > 0) {
    ssize_t n = ::write(fd_, p, left);
    if (n < 0) return env::IOErr("raft-log write");
    p += n;
    left -= n;
  }
  return sync ? SyncFile() : Status::OK();
}

// REQUIRES: raft mutex held (reads the volatile deque).
void RaftLog::PreparePersist(PersistBatch* batch) const {
  batch->first = durable_index();
  batch->upto = last_index();
  batch->gen = gen_.load(std::memory_order_acquire);
  batch->entries.clear();
  for (uint64_t i = batch->first + 1; i <= batch->upto; i++) batch->entries.push_back(EntryRef(i));
}

// Runs WITHOUT the raft mutex: one buffered write + one fsync for the whole
// batch (group commit) that never stalls proposals or replication. The
// durable cursor is advanced under file_mu_, so overlapping batches from
// concurrent committers (persister thread + AppendEntries handlers) each
// write only the still-missing suffix, in order.
Status RaftLog::CommitPersist(const PersistBatch& batch, uint64_t* durable_out) {
  std::lock_guard<std::mutex> fl(file_mu_);
  uint64_t durable = durable_index_.load(std::memory_order_relaxed);
  if (gen_.load(std::memory_order_acquire) != batch.gen) {
    // A truncation or rewrite invalidated this snapshot; writing it could
    // resurrect dead entries. The caller must not ack batch.upto.
    *durable_out = durable;
    return Status::OK();
  }
  uint64_t from = durable + 1;
  if (from <= batch.first) from = batch.first + 1;  // cannot happen; guard anyway
  if (durable >= batch.upto) {
    *durable_out = durable;
    return Status::OK();
  }
  std::string buf;
  for (uint64_t i = from; i <= batch.upto; i++) FrameEntry(batch.entries[i - batch.first - 1], &buf);
  const char* p = buf.data();
  size_t left = buf.size();
  while (left > 0) {
    ssize_t n = ::write(fd_, p, left);
    if (n < 0) return env::IOErr("raft-log write");
    p += n;
    left -= n;
  }
  Status s = SyncFile();
  if (!s.ok()) return s;
  durable_index_.store(batch.upto, std::memory_order_release);
  *durable_out = batch.upto;
  return Status::OK();
}

// REQUIRES: raft mutex held.
Status RaftLog::TruncateSuffix(uint64_t from_index) {
  if (from_index > last_index()) return Status::OK();
  assert(from_index > base_index_);
  while (!entries_.empty() && entries_.back().index >= from_index) entries_.pop_back();
  // Invalidate in-flight persists BEFORE taking file_mu_: whichever order
  // the file writes land in, replay stays correct (stale entries written
  // before the TRUNC record are dropped by it; a persist that loses the
  // race sees the new generation and aborts).
  gen_.fetch_add(1, std::memory_order_release);
  std::lock_guard<std::mutex> fl(file_mu_);
  if (durable_index_.load(std::memory_order_relaxed) >= from_index) {
    // Dead entries are on disk: record the truncation durably so replay
    // discards them too. If they were volatile-only, memory pop suffices.
    std::string payload;
    PutVarint64(&payload, from_index);
    Status s = AppendRecord(kRecTrunc, payload, /*sync=*/true);
    if (!s.ok()) return s;
    durable_index_.store(from_index - 1, std::memory_order_release);
  }
  return Status::OK();
}

// REQUIRES: raft mutex held.
Status RaftLog::RewriteFile() {
  // Abort in-flight persists (their entries are all included in the rewrite)
  // and take the file lock so nobody writes to the fd being swapped out.
  gen_.fetch_add(1, std::memory_order_release);
  std::lock_guard<std::mutex> fl(file_mu_);
  std::string tmp = path_ + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) return env::IOErr("open raft-log.tmp");

  std::string buf;
  {
    std::string payload;
    payload.push_back(static_cast<char>(kRecSnap));
    PutVarint64(&payload, base_index_);
    PutVarint64(&payload, base_term_);
    PutFixed32(&buf, crc32c::Mask(crc32c::Value(payload.data(), payload.size())));
    PutFixed32(&buf, static_cast<uint32_t>(payload.size()));
    buf.append(payload);
  }
  for (const auto& e : entries_) {
    std::string payload;
    payload.push_back(static_cast<char>(kRecEntry));
    PutVarint64(&payload, e.term);
    PutVarint64(&payload, e.index);
    PutLengthPrefixed(&payload, e.data);
    PutFixed32(&buf, crc32c::Mask(crc32c::Value(payload.data(), payload.size())));
    PutFixed32(&buf, static_cast<uint32_t>(payload.size()));
    buf.append(payload);
  }

  const char* p = buf.data();
  size_t left = buf.size();
  while (left > 0) {
    ssize_t n = ::write(fd, p, left);
    if (n < 0) {
      ::close(fd);
      return env::IOErr("write raft-log.tmp");
    }
    p += n;
    left -= n;
  }
  if (::fsync(fd) != 0) {
    ::close(fd);
    return env::IOErr("fsync raft-log.tmp");
  }
  ::close(fd);
  if (::rename(tmp.c_str(), path_.c_str()) != 0) return env::IOErr("rename raft-log.tmp");
  Status s = env::FsyncDir(dir_);
  if (!s.ok()) return s;

  // Reopen the append handle on the new file.
  if (fd_ >= 0) ::close(fd_);
  fd_ = ::open(path_.c_str(), O_WRONLY | O_APPEND, 0644);
  if (fd_ < 0) return env::IOErr("reopen raft-log");
  durable_index_.store(last_index(), std::memory_order_release);
  return Status::OK();
}

Status RaftLog::CompactPrefix(uint64_t index, uint64_t term) {
  assert(index >= base_index_);
  if (index == base_index_) return Status::OK();
  while (!entries_.empty() && entries_.front().index <= index) entries_.pop_front();
  base_index_ = index;
  base_term_ = term;
  return RewriteFile();
}

Status RaftLog::Reset(uint64_t index, uint64_t term) {
  entries_.clear();
  base_index_ = index;
  base_term_ = term;
  return RewriteFile();
}

// ---------------------------------------------------------------------------
// HardState
// ---------------------------------------------------------------------------

Status SaveHardState(const std::string& dir, const HardState& hs) {
  std::string data;
  PutFixed64(&data, hs.term);
  PutFixed32(&data, hs.voted_for);
  PutFixed32(&data, crc32c::Mask(crc32c::Value(data.data(), data.size())));
  // WriteFileAtomic fsyncs the file and directory: the state is durable
  // before any RPC response that depends on it goes out.
  return env::WriteFileAtomic(dir + "/hardstate", data);
}

Status LoadHardState(const std::string& dir, HardState* hs) {
  std::string data;
  std::string path = dir + "/hardstate";
  if (!env::FileExists(path)) return Status::NotFound("no hardstate");
  Status s = env::ReadFileToString(path, &data);
  if (!s.ok()) return s;
  if (data.size() != 16) return Status::Corruption("bad hardstate size");
  uint32_t crc = crc32c::Unmask(DecodeFixed32(data.data() + 12));
  if (crc32c::Value(data.data(), 12) != crc) return Status::Corruption("hardstate crc");
  hs->term = DecodeFixed64(data.data());
  hs->voted_for = DecodeFixed32(data.data() + 8);
  return Status::OK();
}

}  // namespace raft
}  // namespace minietcd
