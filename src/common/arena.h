#pragma once

// Bump allocator backing the memtable skiplist. Nodes and entry payloads are
// allocated here and freed all at once when the memtable is dropped, which
// keeps the write path free of per-key malloc/free churn.

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace minietcd {

class Arena {
 public:
  Arena() : alloc_ptr_(nullptr), alloc_bytes_remaining_(0), memory_usage_(0) {}
  Arena(const Arena&) = delete;
  Arena& operator=(const Arena&) = delete;

  char* Allocate(size_t bytes) {
    assert(bytes > 0);
    if (bytes <= alloc_bytes_remaining_) {
      char* r = alloc_ptr_;
      alloc_ptr_ += bytes;
      alloc_bytes_remaining_ -= bytes;
      return r;
    }
    return AllocateFallback(bytes);
  }

  char* AllocateAligned(size_t bytes) {
    const size_t align = sizeof(void*);
    size_t mod = reinterpret_cast<uintptr_t>(alloc_ptr_) & (align - 1);
    size_t slop = (mod == 0 ? 0 : align - mod);
    if (bytes + slop <= alloc_bytes_remaining_) {
      char* r = alloc_ptr_ + slop;
      alloc_ptr_ += bytes + slop;
      alloc_bytes_remaining_ -= bytes + slop;
      return r;
    }
    return AllocateFallback(bytes);  // fallback blocks are malloc-aligned
  }

  size_t MemoryUsage() const { return memory_usage_.load(std::memory_order_relaxed); }

 private:
  static constexpr size_t kBlockSize = 4096;

  char* AllocateFallback(size_t bytes) {
    if (bytes > kBlockSize / 4) return AllocateNewBlock(bytes);
    // Waste the remainder of the current block; amortized fine.
    alloc_ptr_ = AllocateNewBlock(kBlockSize);
    alloc_bytes_remaining_ = kBlockSize;
    char* r = alloc_ptr_;
    alloc_ptr_ += bytes;
    alloc_bytes_remaining_ -= bytes;
    return r;
  }

  char* AllocateNewBlock(size_t block_bytes) {
    blocks_.push_back(std::make_unique<char[]>(block_bytes));
    memory_usage_.fetch_add(block_bytes + sizeof(void*), std::memory_order_relaxed);
    return blocks_.back().get();
  }

  char* alloc_ptr_;
  size_t alloc_bytes_remaining_;
  std::vector<std::unique_ptr<char[]>> blocks_;
  std::atomic<size_t> memory_usage_;
};

}  // namespace minietcd
