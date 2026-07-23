#include "common/crc32c.h"

namespace minietcd {
namespace crc32c {

namespace {

// Byte-at-a-time table for CRC-32C, reflected polynomial 0x82F63B78.
struct Table {
  uint32_t t[256];
  Table() {
    for (uint32_t i = 0; i < 256; i++) {
      uint32_t c = i;
      for (int k = 0; k < 8; k++) c = (c & 1) ? (0x82F63B78u ^ (c >> 1)) : (c >> 1);
      t[i] = c;
    }
  }
};

const Table& GetTable() {
  static Table table;
  return table;
}

}  // namespace

uint32_t Extend(uint32_t crc, const char* data, size_t n) {
  const Table& table = GetTable();
  uint32_t c = crc ^ 0xFFFFFFFFu;
  const unsigned char* p = reinterpret_cast<const unsigned char*>(data);
  for (size_t i = 0; i < n; i++) c = table.t[(c ^ p[i]) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

uint32_t Value(const char* data, size_t n) { return Extend(0, data, n); }

}  // namespace crc32c
}  // namespace minietcd
