#pragma once

// Bloom filter over user keys, one filter per SSTable. With the default
// 10 bits/key the false-positive rate is ~1%, which skips ~99% of the disk
// reads for keys that live in another (or no) SSTable — the main reason
// point-reads stay fast as levels accumulate.

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace minietcd {

class BloomFilterPolicy {
 public:
  explicit BloomFilterPolicy(int bits_per_key);

  // Serializes a filter for `keys` into *dst (appended).
  void CreateFilter(const std::vector<std::string_view>& keys, std::string* dst) const;

  // False positives allowed, false negatives never.
  bool KeyMayMatch(std::string_view key, std::string_view filter) const;

 private:
  int bits_per_key_;
  int k_;  // number of probes
};

}  // namespace minietcd
