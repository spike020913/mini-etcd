#pragma once

// Little-endian fixed-width and varint encoders, LevelDB-style.
// All multi-byte integers in on-disk formats go through these helpers so the
// files are byte-identical across architectures.

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace minietcd {

inline void PutFixed32(std::string* dst, uint32_t v) {
  char buf[4];
  buf[0] = static_cast<char>(v);
  buf[1] = static_cast<char>(v >> 8);
  buf[2] = static_cast<char>(v >> 16);
  buf[3] = static_cast<char>(v >> 24);
  dst->append(buf, 4);
}

inline void PutFixed64(std::string* dst, uint64_t v) {
  char buf[8];
  for (int i = 0; i < 8; i++) buf[i] = static_cast<char>(v >> (8 * i));
  dst->append(buf, 8);
}

inline uint32_t DecodeFixed32(const char* p) {
  uint32_t v;
  std::memcpy(&v, p, 4);
#if defined(__BIG_ENDIAN__)
  v = __builtin_bswap32(v);
#endif
  return v;
}

inline uint64_t DecodeFixed64(const char* p) {
  uint64_t v;
  std::memcpy(&v, p, 8);
#if defined(__BIG_ENDIAN__)
  v = __builtin_bswap64(v);
#endif
  return v;
}

inline void PutVarint32(std::string* dst, uint32_t v) {
  unsigned char buf[5];
  int n = 0;
  while (v >= 0x80) {
    buf[n++] = static_cast<unsigned char>(v) | 0x80;
    v >>= 7;
  }
  buf[n++] = static_cast<unsigned char>(v);
  dst->append(reinterpret_cast<char*>(buf), n);
}

inline void PutVarint64(std::string* dst, uint64_t v) {
  unsigned char buf[10];
  int n = 0;
  while (v >= 0x80) {
    buf[n++] = static_cast<unsigned char>(v) | 0x80;
    v >>= 7;
  }
  buf[n++] = static_cast<unsigned char>(v);
  dst->append(reinterpret_cast<char*>(buf), n);
}

// Parse a varint from [p, limit); returns the new position or nullptr on
// malformed input. Result stored in *v.
inline const char* GetVarint32Ptr(const char* p, const char* limit, uint32_t* v) {
  uint32_t result = 0;
  for (uint32_t shift = 0; shift <= 28 && p < limit; shift += 7) {
    uint32_t byte = static_cast<unsigned char>(*p++);
    if (byte & 0x80) {
      result |= (byte & 0x7f) << shift;
    } else {
      result |= byte << shift;
      *v = result;
      return p;
    }
  }
  return nullptr;
}

inline const char* GetVarint64Ptr(const char* p, const char* limit, uint64_t* v) {
  uint64_t result = 0;
  for (uint32_t shift = 0; shift <= 63 && p < limit; shift += 7) {
    uint64_t byte = static_cast<unsigned char>(*p++);
    if (byte & 0x80) {
      result |= (byte & 0x7f) << shift;
    } else {
      result |= byte << shift;
      *v = result;
      return p;
    }
  }
  return nullptr;
}

inline bool GetVarint32(std::string_view* input, uint32_t* v) {
  const char* p = GetVarint32Ptr(input->data(), input->data() + input->size(), v);
  if (p == nullptr) return false;
  input->remove_prefix(p - input->data());
  return true;
}

inline bool GetVarint64(std::string_view* input, uint64_t* v) {
  const char* p = GetVarint64Ptr(input->data(), input->data() + input->size(), v);
  if (p == nullptr) return false;
  input->remove_prefix(p - input->data());
  return true;
}

inline void PutLengthPrefixed(std::string* dst, std::string_view s) {
  PutVarint32(dst, static_cast<uint32_t>(s.size()));
  dst->append(s.data(), s.size());
}

inline bool GetLengthPrefixed(std::string_view* input, std::string_view* out) {
  uint32_t len;
  if (!GetVarint32(input, &len) || input->size() < len) return false;
  *out = std::string_view(input->data(), len);
  input->remove_prefix(len);
  return true;
}

}  // namespace minietcd
