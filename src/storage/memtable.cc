#include "storage/memtable.h"

#include <cassert>
#include <cstring>

#include "common/coding.h"

namespace minietcd {

namespace {

// Decodes the internal key portion of an arena entry.
std::string_view EntryInternalKey(const char* entry) {
  uint32_t klen = 0;
  const char* p = GetVarint32Ptr(entry, entry + 5, &klen);
  return std::string_view(p, klen);
}

}  // namespace

int MemTable::EntryComparator::operator()(const char* a, const char* b) const {
  return CompareInternalKey(EntryInternalKey(a), EntryInternalKey(b));
}

void MemTable::Add(SequenceNumber seq, ValueType type, std::string_view key,
                   std::string_view value) {
  const size_t ikey_len = key.size() + 8;
  std::string buf;
  buf.reserve(ikey_len + value.size() + 10);
  PutVarint32(&buf, static_cast<uint32_t>(ikey_len));
  AppendInternalKey(&buf, key, seq, type);
  PutVarint32(&buf, static_cast<uint32_t>(value.size()));
  buf.append(value.data(), value.size());

  char* mem = arena_.Allocate(buf.size());
  std::memcpy(mem, buf.data(), buf.size());
  table_.Insert(mem);
  entries_++;
}

bool MemTable::Get(std::string_view key, std::string* value, bool* is_deleted) const {
  // Seek to the newest entry (max tag) for this user key.
  std::string lookup;
  PutVarint32(&lookup, static_cast<uint32_t>(key.size() + 8));
  AppendInternalKey(&lookup, key, kMaxSequenceNumber, kTypeValue);

  Table::Iterator it(&table_);
  it.Seek(lookup.data());
  if (!it.Valid()) return false;

  const char* entry = it.key();
  std::string_view ikey = EntryInternalKey(entry);
  if (ExtractUserKey(ikey) != key) return false;

  if (TagType(ExtractTag(ikey)) == kTypeDeletion) {
    *is_deleted = true;
    return true;
  }
  *is_deleted = false;
  const char* vptr = ikey.data() + ikey.size();
  uint32_t vlen = 0;
  vptr = GetVarint32Ptr(vptr, vptr + 5, &vlen);
  value->assign(vptr, vlen);
  return true;
}

class MemTableIterator : public InternalIterator {
 public:
  explicit MemTableIterator(const MemTable* mem) : iter_(&mem->table_) {}

  bool Valid() const override { return iter_.Valid(); }
  void SeekToFirst() override {
    iter_.SeekToFirst();
    Decode();
  }
  void Seek(std::string_view internal_key) override {
    seek_buf_.clear();
    PutVarint32(&seek_buf_, static_cast<uint32_t>(internal_key.size()));
    seek_buf_.append(internal_key);
    iter_.Seek(seek_buf_.data());
    Decode();
  }
  void Next() override {
    iter_.Next();
    Decode();
  }
  const ParsedEntry& entry() const override { return entry_; }

 private:
  void Decode() {
    if (!iter_.Valid()) return;
    const char* e = iter_.key();
    uint32_t klen = 0;
    const char* p = GetVarint32Ptr(e, e + 5, &klen);
    std::string_view ikey(p, klen);
    entry_.user_key = ExtractUserKey(ikey);
    uint64_t tag = ExtractTag(ikey);
    entry_.seq = TagSequence(tag);
    entry_.type = TagType(tag);
    const char* vp = p + klen;
    uint32_t vlen = 0;
    vp = GetVarint32Ptr(vp, vp + 5, &vlen);
    entry_.value = std::string_view(vp, vlen);
  }

  MemTable::Table::Iterator iter_;
  std::string seek_buf_;
  ParsedEntry entry_;
};

std::unique_ptr<InternalIterator> MemTable::NewIterator() const {
  return std::make_unique<MemTableIterator>(this);
}

}  // namespace minietcd
