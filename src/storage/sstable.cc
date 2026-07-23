#include "storage/sstable.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>

#include "common/coding.h"
#include "common/crc32c.h"
#include "common/env.h"

namespace minietcd {

static constexpr uint64_t kTableMagic = 0x6d696e6965746364ull;  // "minietcd"
static constexpr size_t kFooterSize = 8 * 5 + 4 + 8;            // 52

// ---------------------------------------------------------------------------
// TableBuilder
// ---------------------------------------------------------------------------

TableBuilder::TableBuilder(std::string path, TableOptions opts)
    : path_(std::move(path)), opts_(opts), bloom_(opts.bloom_bits_per_key) {
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd_ < 0) status_ = env::IOErr("open sstable " + path_);
}

TableBuilder::~TableBuilder() {
  if (fd_ >= 0) ::close(fd_);
}

Status TableBuilder::WriteRaw(std::string_view data) {
  const char* p = data.data();
  size_t left = data.size();
  while (left > 0) {
    ssize_t n = ::write(fd_, p, left);
    if (n < 0) return env::IOErr("write sstable");
    p += n;
    left -= n;
  }
  offset_ += data.size();
  return Status::OK();
}

void TableBuilder::Add(std::string_view user_key, SequenceNumber seq, ValueType type,
                       std::string_view value) {
  if (!status_.ok()) return;
  if (num_entries_ == 0) min_user_key_.assign(user_key);
  max_user_key_.assign(user_key);

  std::string ikey;
  AppendInternalKey(&ikey, user_key, seq, type);

  PutVarint32(&block_buf_, static_cast<uint32_t>(ikey.size()));
  block_buf_.append(ikey);
  PutVarint32(&block_buf_, static_cast<uint32_t>(value.size()));
  block_buf_.append(value.data(), value.size());
  last_ikey_in_block_ = std::move(ikey);
  num_entries_++;

  // Only add distinct user keys to the bloom (versions share the user key).
  if (filter_keys_owned_.empty() || filter_keys_owned_.back() != user_key) {
    filter_keys_owned_.emplace_back(user_key);
  }

  if (block_buf_.size() >= opts_.block_size) FlushBlock();
}

void TableBuilder::FlushBlock() {
  if (block_buf_.empty()) return;
  IndexEntry e;
  e.last_ikey = last_ikey_in_block_;
  e.offset = offset_;
  e.size = block_buf_.size();
  Status s = WriteRaw(block_buf_);
  if (!s.ok()) {
    status_ = s;
    return;
  }
  index_.push_back(std::move(e));
  block_buf_.clear();
}

Status TableBuilder::Finish() {
  if (!status_.ok()) return status_;
  FlushBlock();

  // Filter block.
  uint64_t filter_off = offset_;
  std::string filter;
  {
    std::vector<std::string_view> keys(filter_keys_owned_.begin(), filter_keys_owned_.end());
    bloom_.CreateFilter(keys, &filter);
  }
  Status s = WriteRaw(filter);
  if (!s.ok()) return s;
  uint64_t filter_size = filter.size();

  // Index block.
  uint64_t index_off = offset_;
  std::string index;
  for (const auto& e : index_) {
    PutLengthPrefixed(&index, e.last_ikey);
    PutFixed64(&index, e.offset);
    PutFixed64(&index, e.size);
  }
  s = WriteRaw(index);
  if (!s.ok()) return s;
  uint64_t index_size = index.size();

  // Footer.
  std::string footer;
  PutFixed64(&footer, filter_off);
  PutFixed64(&footer, filter_size);
  PutFixed64(&footer, index_off);
  PutFixed64(&footer, index_size);
  PutFixed64(&footer, num_entries_);
  PutFixed32(&footer, crc32c::Mask(crc32c::Value(index.data(), index.size())));
  PutFixed64(&footer, kTableMagic);
  s = WriteRaw(footer);
  if (!s.ok()) return s;

  if (::fsync(fd_) != 0) return env::IOErr("fsync sstable");
  ::close(fd_);
  fd_ = -1;
  return Status::OK();
}

void TableBuilder::Abandon() {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
  env::RemoveFile(path_);
}

// ---------------------------------------------------------------------------
// Table (reader)
// ---------------------------------------------------------------------------

Table::~Table() {
  if (fd_ >= 0) ::close(fd_);
}

Status Table::ReadBlock(uint64_t offset, uint64_t size, std::string* out) const {
  out->resize(size);
  ssize_t n = ::pread(fd_, &(*out)[0], size, offset);
  if (n < 0 || static_cast<uint64_t>(n) != size) return env::IOErr("pread sstable");
  return Status::OK();
}

Status Table::Open(const std::string& path, TableOptions opts, std::shared_ptr<Table>* out) {
  std::shared_ptr<Table> t(new Table());
  t->bloom_ = BloomFilterPolicy(opts.bloom_bits_per_key);
  t->fd_ = ::open(path.c_str(), O_RDONLY);
  if (t->fd_ < 0) return env::IOErr("open sstable " + path);

  int64_t fsize = env::FileSize(path);
  if (fsize < static_cast<int64_t>(kFooterSize)) return Status::Corruption("sstable too small");

  std::string footer;
  Status s = t->ReadBlock(fsize - kFooterSize, kFooterSize, &footer);
  if (!s.ok()) return s;
  const char* p = footer.data();
  uint64_t filter_off = DecodeFixed64(p);
  uint64_t filter_size = DecodeFixed64(p + 8);
  uint64_t index_off = DecodeFixed64(p + 16);
  uint64_t index_size = DecodeFixed64(p + 24);
  t->num_entries_ = DecodeFixed64(p + 32);
  uint32_t index_crc = crc32c::Unmask(DecodeFixed32(p + 40));
  uint64_t magic = DecodeFixed64(p + 44);
  if (magic != kTableMagic) return Status::Corruption("bad sstable magic: " + path);

  s = t->ReadBlock(filter_off, filter_size, &t->filter_);
  if (!s.ok()) return s;

  std::string index;
  s = t->ReadBlock(index_off, index_size, &index);
  if (!s.ok()) return s;
  if (crc32c::Value(index.data(), index.size()) != index_crc)
    return Status::Corruption("sstable index crc mismatch: " + path);

  std::string_view in(index);
  while (!in.empty()) {
    IndexEntry e;
    std::string_view k;
    if (!GetLengthPrefixed(&in, &k) || in.size() < 16)
      return Status::Corruption("bad sstable index entry");
    e.last_ikey.assign(k);
    e.offset = DecodeFixed64(in.data());
    e.size = DecodeFixed64(in.data() + 8);
    in.remove_prefix(16);
    t->index_.push_back(std::move(e));
  }
  *out = std::move(t);
  return Status::OK();
}

size_t Table::FindBlock(std::string_view ikey) const {
  // First block whose last_ikey >= ikey (internal-key order).
  size_t lo = 0, hi = index_.size();
  while (lo < hi) {
    size_t mid = (lo + hi) / 2;
    if (CompareInternalKey(index_[mid].last_ikey, ikey) < 0) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

bool Table::Get(std::string_view user_key, std::string* value, bool* is_deleted) const {
  if (!bloom_.KeyMayMatch(user_key, filter_)) return false;

  std::string seek;
  AppendInternalKey(&seek, user_key, kMaxSequenceNumber, kTypeValue);
  size_t b = FindBlock(seek);
  if (b >= index_.size()) return false;

  std::string block;
  if (!ReadBlock(index_[b].offset, index_[b].size, &block).ok()) return false;

  // Scan for the first (newest) entry of user_key; see docs/DESIGN.md for the
  // argument that it cannot live in a later block.
  std::string_view in(block);
  while (!in.empty()) {
    std::string_view ikey, val;
    if (!GetLengthPrefixed(&in, &ikey) || !GetLengthPrefixed(&in, &val)) return false;
    std::string_view ukey = ExtractUserKey(ikey);
    if (ukey == user_key) {
      if (TagType(ExtractTag(ikey)) == kTypeDeletion) {
        *is_deleted = true;
      } else {
        *is_deleted = false;
        value->assign(val);
      }
      return true;
    }
    if (ukey > user_key) return false;
  }
  return false;
}

// Iterates data blocks sequentially; one block in memory at a time.
class TableIterator : public InternalIterator {
 public:
  explicit TableIterator(const Table* t) : t_(t) {}

  bool Valid() const override { return valid_; }

  void SeekToFirst() override {
    block_idx_ = 0;
    LoadBlock();
    ParseNext();
  }

  void Seek(std::string_view internal_key) override {
    block_idx_ = t_->FindBlock(internal_key);
    LoadBlock();
    ParseNext();
    // Skip entries < target within the block.
    std::string target(internal_key);
    while (valid_) {
      std::string cur;
      AppendInternalKey(&cur, entry_.user_key, entry_.seq, entry_.type);
      if (CompareInternalKey(cur, target) >= 0) break;
      ParseNext();
    }
  }

  void Next() override { ParseNext(); }

  const ParsedEntry& entry() const override { return entry_; }

 private:
  void LoadBlock() {
    in_ = std::string_view();
    if (block_idx_ >= t_->index_.size()) return;
    const auto& e = t_->index_[block_idx_];
    if (t_->ReadBlock(e.offset, e.size, &block_).ok()) in_ = block_;
  }

  void ParseNext() {
    while (true) {
      if (!in_.empty()) {
        std::string_view ikey, val;
        if (GetLengthPrefixed(&in_, &ikey) && GetLengthPrefixed(&in_, &val)) {
          entry_.user_key = ExtractUserKey(ikey);
          uint64_t tag = ExtractTag(ikey);
          entry_.seq = TagSequence(tag);
          entry_.type = TagType(tag);
          entry_.value = val;
          valid_ = true;
          return;
        }
        in_ = std::string_view();  // corrupt block: stop at block boundary
      }
      block_idx_++;
      if (block_idx_ > t_->index_.size() || block_idx_ == t_->index_.size()) {
        valid_ = false;
        return;
      }
      LoadBlock();
    }
  }

  const Table* t_;
  size_t block_idx_ = 0;
  std::string block_;
  std::string_view in_;
  ParsedEntry entry_;
  bool valid_ = false;
};

std::unique_ptr<InternalIterator> Table::NewIterator() const {
  return std::make_unique<TableIterator>(this);
}

}  // namespace minietcd
