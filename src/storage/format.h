#pragma once

// Internal key format shared by the memtable, WAL and SSTables.
//
// Every mutation is stamped with a monotonically increasing sequence number.
// An *internal key* is:
//
//     user_key | tag(8 bytes, little-endian)     tag = (sequence << 8) | type
//
// Internal keys order by: user_key ascending, then tag DESCENDING — so for a
// given user key the newest version sorts first. Deletes are just entries of
// type kTypeDeletion ("tombstones"); they shadow older versions and are
// dropped during the bottom-most compaction.

#include <cstdint>
#include <string>
#include <string_view>

#include "common/coding.h"

namespace minietcd {

enum ValueType : uint8_t {
  kTypeDeletion = 0x0,
  kTypeValue = 0x1,
};

using SequenceNumber = uint64_t;
// Top 8 bits reserved for the type in the tag.
static constexpr SequenceNumber kMaxSequenceNumber = ((1ull << 56) - 1);

inline uint64_t PackTag(SequenceNumber seq, ValueType t) { return (seq << 8) | t; }
inline SequenceNumber TagSequence(uint64_t tag) { return tag >> 8; }
inline ValueType TagType(uint64_t tag) { return static_cast<ValueType>(tag & 0xff); }

inline void AppendInternalKey(std::string* dst, std::string_view user_key, SequenceNumber seq,
                              ValueType t) {
  dst->append(user_key.data(), user_key.size());
  PutFixed64(dst, PackTag(seq, t));
}

inline std::string_view ExtractUserKey(std::string_view internal_key) {
  return internal_key.substr(0, internal_key.size() - 8);
}

inline uint64_t ExtractTag(std::string_view internal_key) {
  return DecodeFixed64(internal_key.data() + internal_key.size() - 8);
}

// user_key ascending, tag (i.e. sequence) descending.
inline int CompareInternalKey(std::string_view a, std::string_view b) {
  int r = ExtractUserKey(a).compare(ExtractUserKey(b));
  if (r != 0) return r;
  uint64_t ta = ExtractTag(a), tb = ExtractTag(b);
  if (ta > tb) return -1;  // newer first
  if (ta < tb) return +1;
  return 0;
}

// A decoded entry, viewing memory owned by an iterator.
struct ParsedEntry {
  std::string_view user_key;
  SequenceNumber seq = 0;
  ValueType type = kTypeValue;
  std::string_view value;
};

// Iterator over internal entries in internal-key order. Implemented by the
// memtable and SSTable readers; merged k-ways during compaction and scans.
class InternalIterator {
 public:
  virtual ~InternalIterator() = default;
  virtual bool Valid() const = 0;
  virtual void SeekToFirst() = 0;
  // Positions at the first entry >= internal_key (internal-key order).
  virtual void Seek(std::string_view internal_key) = 0;
  virtual void Next() = 0;
  virtual const ParsedEntry& entry() const = 0;
};

}  // namespace minietcd
