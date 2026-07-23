#pragma once

// In-memory write buffer: an arena-backed skiplist of internal keys.
// Writers append under the engine mutex; readers are lock-free.
//
// Entry layout inside the arena (single contiguous allocation):
//   varint32 internal_key_len | user_key | tag(8) | varint32 value_len | value

#include <memory>
#include <string>
#include <string_view>

#include "common/arena.h"
#include "storage/format.h"
#include "storage/skiplist.h"

namespace minietcd {

class MemTable {
 public:
  MemTable() : table_(EntryComparator(), &arena_) {}
  MemTable(const MemTable&) = delete;
  MemTable& operator=(const MemTable&) = delete;

  // REQUIRES: engine write mutex held.
  void Add(SequenceNumber seq, ValueType type, std::string_view key, std::string_view value);

  // Returns true if this memtable has an opinion about `key`:
  //   *found_value filled for kTypeValue; *is_deleted=true for a tombstone.
  bool Get(std::string_view key, std::string* value, bool* is_deleted) const;

  size_t ApproximateMemoryUsage() const { return arena_.MemoryUsage(); }
  uint64_t entries() const { return entries_; }

  std::unique_ptr<InternalIterator> NewIterator() const;

 private:
  struct EntryComparator {
    // Entries are length-prefixed internal keys; value trails behind.
    int operator()(const char* a, const char* b) const;
  };
  using Table = SkipList<const char*, EntryComparator>;

  friend class MemTableIterator;

  Arena arena_;
  Table table_;
  uint64_t entries_ = 0;
};

}  // namespace minietcd
