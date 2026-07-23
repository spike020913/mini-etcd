#include "storage/bloom.h"

namespace minietcd {

namespace {

// 64-bit FNV-1a; double-hashing derives the k probe positions from one hash
// (Kirsch & Mitzenmacher), same trick LevelDB uses.
uint64_t Hash64(std::string_view s) {
  uint64_t h = 1469598103934665603ull;
  for (unsigned char c : s) {
    h ^= c;
    h *= 1099511628211ull;
  }
  return h;
}

}  // namespace

BloomFilterPolicy::BloomFilterPolicy(int bits_per_key) : bits_per_key_(bits_per_key) {
  k_ = static_cast<int>(bits_per_key * 0.69);  // bits_per_key * ln(2)
  if (k_ < 1) k_ = 1;
  if (k_ > 30) k_ = 30;
}

void BloomFilterPolicy::CreateFilter(const std::vector<std::string_view>& keys,
                                     std::string* dst) const {
  size_t bits = keys.size() * bits_per_key_;
  if (bits < 64) bits = 64;
  size_t bytes = (bits + 7) / 8;
  bits = bytes * 8;

  const size_t init_size = dst->size();
  dst->resize(init_size + bytes, 0);
  dst->push_back(static_cast<char>(k_));  // remember probe count in the filter
  char* array = &(*dst)[init_size];

  for (std::string_view key : keys) {
    uint64_t h = Hash64(key);
    const uint64_t delta = (h >> 33) | (h << 31);
    for (int j = 0; j < k_; j++) {
      const uint64_t bitpos = h % bits;
      array[bitpos / 8] |= (1 << (bitpos % 8));
      h += delta;
    }
  }
}

bool BloomFilterPolicy::KeyMayMatch(std::string_view key, std::string_view filter) const {
  if (filter.size() < 2) return true;
  const size_t bits = (filter.size() - 1) * 8;
  const int k = static_cast<unsigned char>(filter[filter.size() - 1]);
  if (k > 30) return true;  // reserved for future encodings; treat as match

  uint64_t h = Hash64(key);
  const uint64_t delta = (h >> 33) | (h << 31);
  for (int j = 0; j < k; j++) {
    const uint64_t bitpos = h % bits;
    if ((filter[bitpos / 8] & (1 << (bitpos % 8))) == 0) return false;
    h += delta;
  }
  return true;
}

}  // namespace minietcd
