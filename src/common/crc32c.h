#pragma once

#include <cstddef>
#include <cstdint>

namespace minietcd {
namespace crc32c {

// CRC-32C (Castagnoli). Used to detect torn/corrupt records in the WAL,
// the raft log file, and SSTable footers.
uint32_t Value(const char* data, size_t n);
uint32_t Extend(uint32_t init_crc, const char* data, size_t n);

// Masking, borrowed from LevelDB: storing a CRC of data that itself embeds
// CRCs is error prone, so stored CRCs are rotated + offset.
inline uint32_t Mask(uint32_t crc) { return ((crc >> 15) | (crc << 17)) + 0xa282ead8ul; }
inline uint32_t Unmask(uint32_t masked) {
  uint32_t rot = masked - 0xa282ead8ul;
  return ((rot >> 17) | (rot << 15));
}

}  // namespace crc32c
}  // namespace minietcd
