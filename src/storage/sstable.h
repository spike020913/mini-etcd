#pragma once

// Immutable sorted table (SSTable).
//
// File layout:
//
//   +---------------------+
//   | data block 0        |   entries: iklen(v) | internal_key | vlen(v) | value
//   | data block 1        |   (~block_size bytes per block, no compression)
//   | ...                 |
//   +---------------------+
//   | filter block        |   one bloom filter over all user keys
//   +---------------------+
//   | index block         |   per data block: len(v) | last_internal_key
//   |                     |                   | offset(8) | size(8)
//   +---------------------+
//   | footer (52 bytes)   |   filter_off/size, index_off/size,
//   |                     |   num_entries, index_crc(4), magic(8)
//   +---------------------+
//
// The index and filter are small and kept in memory by the reader; point
// lookups do bloom check -> binary search of the index -> one pread of a
// single data block.

#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "storage/bloom.h"
#include "storage/format.h"

namespace minietcd {

struct TableOptions {
  size_t block_size = 4096;
  int bloom_bits_per_key = 10;
};

class TableBuilder {
 public:
  TableBuilder(std::string path, TableOptions opts);
  ~TableBuilder();

  // Entries MUST arrive in ascending internal-key order.
  void Add(std::string_view user_key, SequenceNumber seq, ValueType type, std::string_view value);

  Status Finish();  // writes filter/index/footer and fsyncs the file
  void Abandon();   // deletes the partial file

  uint64_t NumEntries() const { return num_entries_; }
  uint64_t FileSize() const { return offset_; }
  const std::string& min_user_key() const { return min_user_key_; }
  const std::string& max_user_key() const { return max_user_key_; }

 private:
  void FlushBlock();
  Status WriteRaw(std::string_view data);

  std::string path_;
  TableOptions opts_;
  BloomFilterPolicy bloom_;
  int fd_ = -1;
  Status status_;

  std::string block_buf_;
  std::string last_ikey_in_block_;
  struct IndexEntry {
    std::string last_ikey;
    uint64_t offset, size;
  };
  std::vector<IndexEntry> index_;
  std::vector<std::string> filter_keys_owned_;  // user keys for the bloom
  uint64_t offset_ = 0;
  uint64_t num_entries_ = 0;
  std::string min_user_key_, max_user_key_;
};

class Table {
 public:
  static Status Open(const std::string& path, TableOptions opts, std::shared_ptr<Table>* out);
  ~Table();

  // Newest version of user_key in this table. Returns true if the table has
  // an opinion (either a live value or a tombstone).
  bool Get(std::string_view user_key, std::string* value, bool* is_deleted) const;

  // Sequential scan over all entries (compaction) or seek-based (range).
  std::unique_ptr<InternalIterator> NewIterator() const;

  uint64_t num_entries() const { return num_entries_; }

 private:
  friend class TableIterator;
  Table() : bloom_(10) {}

  Status ReadBlock(uint64_t offset, uint64_t size, std::string* out) const;
  // Index of first block whose last key >= ikey, or index_.size().
  size_t FindBlock(std::string_view ikey) const;

  struct IndexEntry {
    std::string last_ikey;
    uint64_t offset, size;
  };

  int fd_ = -1;
  BloomFilterPolicy bloom_;
  std::string filter_;
  std::vector<IndexEntry> index_;
  uint64_t num_entries_ = 0;
};

}  // namespace minietcd
