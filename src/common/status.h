#pragma once

#include <string>

namespace minietcd {

// Lightweight status object used across the storage engine and raft layers.
class Status {
 public:
  Status() : code_(kOk) {}

  static Status OK() { return Status(); }
  static Status NotFound(std::string m = "") { return Status(kNotFound, std::move(m)); }
  static Status Corruption(std::string m = "") { return Status(kCorruption, std::move(m)); }
  static Status IOError(std::string m = "") { return Status(kIOError, std::move(m)); }
  static Status InvalidArgument(std::string m = "") { return Status(kInvalid, std::move(m)); }
  static Status NotLeader(std::string m = "") { return Status(kNotLeader, std::move(m)); }
  static Status Timeout(std::string m = "") { return Status(kTimeout, std::move(m)); }

  bool ok() const { return code_ == kOk; }
  bool IsNotFound() const { return code_ == kNotFound; }
  bool IsCorruption() const { return code_ == kCorruption; }
  bool IsIOError() const { return code_ == kIOError; }
  bool IsNotLeader() const { return code_ == kNotLeader; }
  bool IsTimeout() const { return code_ == kTimeout; }

  std::string ToString() const {
    static const char* names[] = {"OK",      "NotFound",  "Corruption", "IOError",
                                  "Invalid", "NotLeader", "Timeout"};
    std::string s = names[code_];
    if (!msg_.empty()) s += ": " + msg_;
    return s;
  }

 private:
  enum Code { kOk = 0, kNotFound, kCorruption, kIOError, kInvalid, kNotLeader, kTimeout };
  Status(Code c, std::string m) : code_(c), msg_(std::move(m)) {}
  Code code_;
  std::string msg_;
};

}  // namespace minietcd
