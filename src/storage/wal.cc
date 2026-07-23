#include "storage/wal.h"

#include <fcntl.h>
#include <unistd.h>

#include "common/coding.h"
#include "common/crc32c.h"
#include "common/env.h"
#include "common/logging.h"

namespace minietcd {

// ---------------------------------------------------------------------------
// WriteBatch
// ---------------------------------------------------------------------------

static constexpr size_t kBatchHeader = 12;  // seq(8) + count(4)

void WriteBatch::Clear() {
  rep_.clear();
  rep_.resize(kBatchHeader, '\0');
}

uint32_t WriteBatch::Count() const { return DecodeFixed32(rep_.data() + 8); }

static void SetCount(std::string* rep, uint32_t n) {
  char* p = &(*rep)[8];
  for (int i = 0; i < 4; i++) p[i] = static_cast<char>(n >> (8 * i));
}

void WriteBatch::SetSequence(SequenceNumber seq) {
  char* p = &rep_[0];
  for (int i = 0; i < 8; i++) p[i] = static_cast<char>(seq >> (8 * i));
}

SequenceNumber WriteBatch::Sequence() const { return DecodeFixed64(rep_.data()); }

void WriteBatch::Put(std::string_view key, std::string_view value) {
  SetCount(&rep_, Count() + 1);
  rep_.push_back(static_cast<char>(kTypeValue));
  PutLengthPrefixed(&rep_, key);
  PutLengthPrefixed(&rep_, value);
}

void WriteBatch::Delete(std::string_view key) {
  SetCount(&rep_, Count() + 1);
  rep_.push_back(static_cast<char>(kTypeDeletion));
  PutLengthPrefixed(&rep_, key);
}

WriteBatch WriteBatch::FromRep(std::string rep) {
  WriteBatch b;
  b.rep_ = std::move(rep);
  return b;
}

Status WriteBatch::ForEach(
    const std::function<void(SequenceNumber, ValueType, std::string_view, std::string_view)>& fn)
    const {
  if (rep_.size() < kBatchHeader) return Status::Corruption("batch too small");
  std::string_view in(rep_);
  in.remove_prefix(kBatchHeader);
  SequenceNumber seq = Sequence();
  uint32_t n = Count();
  for (uint32_t i = 0; i < n; i++) {
    if (in.empty()) return Status::Corruption("batch truncated");
    ValueType type = static_cast<ValueType>(in[0]);
    in.remove_prefix(1);
    std::string_view key, value;
    if (!GetLengthPrefixed(&in, &key)) return Status::Corruption("bad batch key");
    if (type == kTypeValue && !GetLengthPrefixed(&in, &value))
      return Status::Corruption("bad batch value");
    fn(seq + i, type, key, value);
  }
  return Status::OK();
}

// ---------------------------------------------------------------------------
// WalWriter
// ---------------------------------------------------------------------------

Status WalWriter::Open(const std::string& path, std::unique_ptr<WalWriter>* out) {
  int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd < 0) return env::IOErr("open wal " + path);
  int64_t size = env::FileSize(path);
  out->reset(new WalWriter(fd, size < 0 ? 0 : size));
  return Status::OK();
}

WalWriter::~WalWriter() {
  if (fd_ >= 0) ::close(fd_);
}

Status WalWriter::AddRecord(std::string_view payload) {
  std::string frame;
  frame.reserve(8 + payload.size());
  PutFixed32(&frame, crc32c::Mask(crc32c::Value(payload.data(), payload.size())));
  PutFixed32(&frame, static_cast<uint32_t>(payload.size()));
  frame.append(payload.data(), payload.size());
  // Single write(2) so a crash tears at most the tail record.
  const char* p = frame.data();
  size_t left = frame.size();
  while (left > 0) {
    ssize_t n = ::write(fd_, p, left);
    if (n < 0) return env::IOErr("wal write");
    p += n;
    left -= n;
  }
  size_ += frame.size();
  return Status::OK();
}

Status WalWriter::Sync() {
#if defined(__APPLE__)
  // fsync on macOS does not force the drive cache; F_FULLFSYNC does.
  if (::fcntl(fd_, F_FULLFSYNC) != 0 && ::fsync(fd_) != 0) return env::IOErr("wal fsync");
#else
  if (::fdatasync(fd_) != 0) return env::IOErr("wal fdatasync");
#endif
  return Status::OK();
}

// ---------------------------------------------------------------------------
// WalReader
// ---------------------------------------------------------------------------

Status WalReader::ReadAll(const std::string& path, std::vector<std::string>* records) {
  records->clear();
  std::string data;
  Status s = env::ReadFileToString(path, &data);
  if (!s.ok()) return s;

  size_t pos = 0;
  while (pos + 8 <= data.size()) {
    uint32_t expected_crc = crc32c::Unmask(DecodeFixed32(data.data() + pos));
    uint32_t len = DecodeFixed32(data.data() + pos + 4);
    if (pos + 8 + len > data.size()) break;  // torn tail
    const char* payload = data.data() + pos + 8;
    if (crc32c::Value(payload, len) != expected_crc) break;  // torn/corrupt tail
    records->emplace_back(payload, len);
    pos += 8 + len;
  }
  if (pos != data.size()) {
    MLOG_WARN("wal %s: dropping %zu trailing bytes (torn write at crash)", path.c_str(),
              data.size() - pos);
  }
  return Status::OK();
}

}  // namespace minietcd
