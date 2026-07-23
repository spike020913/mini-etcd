#pragma once

// The state-machine command carried inside a raft log entry, with a
// hand-rolled binary codec (the consensus core and storage engine have no
// protobuf dependency; only the RPC edge does).
//
// Encoding: op(1) | client_id(8) | seq(varint) | klen(varint) | key
//           [| vlen(varint) | value]                (value only for kPut)

#include <cstdint>
#include <string>
#include <string_view>

#include "common/coding.h"

namespace minietcd {

struct Command {
  enum Op : uint8_t { kNoop = 0, kPut = 1, kDelete = 2 };
  Op op = kNoop;
  uint64_t client_id = 0;  // random 64-bit client identity (session dedup)
  uint64_t seq = 0;        // per-client monotonically increasing
  std::string key, value;

  std::string Encode() const {
    std::string out;
    out.push_back(static_cast<char>(op));
    PutFixed64(&out, client_id);
    PutVarint64(&out, seq);
    PutLengthPrefixed(&out, key);
    if (op == kPut) PutLengthPrefixed(&out, value);
    return out;
  }

  static bool Decode(std::string_view in, Command* cmd) {
    if (in.empty()) {  // raft leader no-op entry
      *cmd = Command{};
      return true;
    }
    if (in.size() < 9) return false;
    cmd->op = static_cast<Op>(in[0]);
    if (cmd->op > kDelete) return false;
    cmd->client_id = DecodeFixed64(in.data() + 1);
    in.remove_prefix(9);
    std::string_view k, v;
    if (!GetVarint64(&in, &cmd->seq) || !GetLengthPrefixed(&in, &k)) return false;
    cmd->key.assign(k);
    if (cmd->op == kPut) {
      if (!GetLengthPrefixed(&in, &v)) return false;
      cmd->value.assign(v);
    }
    return in.empty();
  }
};

}  // namespace minietcd
