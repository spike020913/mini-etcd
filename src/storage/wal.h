#pragma once

// Write-ahead log for the LSM engine, plus the WriteBatch that travels
// through it.
//
// On-disk framing (per record):
//     masked_crc32c(4) | payload_len(4) | payload
//
// One WAL file exists per memtable generation (wal-<n>.log); it is deleted
// once the memtable it backs has been flushed to an SSTable. On recovery the
// tail of the newest file may be torn (crash mid-write): parsing stops at the
// first frame whose CRC or length does not check out, and everything before
// it is replayed. See docs/DESIGN.md "Crash recovery" for why fsync on this
// WAL is OFF by default when running under Raft (the raft log is the
// durability source of truth; the engine replays from applied_index).
//
// WriteBatch payload:
//     sequence(8) | count(4) | count * [ type(1) | klen(v) | key | vlen(v) | value? ]
// (value present only for kTypeValue records)

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage/format.h"

namespace minietcd {

class WriteBatch {
 public:
  WriteBatch() { Clear(); }

  void Put(std::string_view key, std::string_view value);
  void Delete(std::string_view key);
  void Clear();

  uint32_t Count() const;
  void SetSequence(SequenceNumber seq);
  SequenceNumber Sequence() const;
  SequenceNumber MaxSequence() const { return Sequence() + Count() - 1; }

  size_t ApproximateSize() const { return rep_.size(); }
  std::string_view rep() const { return rep_; }
  static WriteBatch FromRep(std::string rep);

  // Invokes fn(seq, type, key, value) for each record, with per-record
  // sequence numbers Sequence(), Sequence()+1, ...
  Status ForEach(
      const std::function<void(SequenceNumber, ValueType, std::string_view, std::string_view)>& fn)
      const;

 private:
  std::string rep_;
};

class WalWriter {
 public:
  static Status Open(const std::string& path, std::unique_ptr<WalWriter>* out);
  ~WalWriter();

  Status AddRecord(std::string_view payload);
  Status Sync();
  uint64_t FileSize() const { return size_; }

 private:
  WalWriter(int fd, uint64_t size) : fd_(fd), size_(size) {}
  int fd_;
  uint64_t size_;
};

class WalReader {
 public:
  // Reads every intact record; tolerates a torn tail (logged, not an error).
  // Corruption strictly before the tail is reported as Corruption.
  static Status ReadAll(const std::string& path, std::vector<std::string>* records);
};

}  // namespace minietcd
