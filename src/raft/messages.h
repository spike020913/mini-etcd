#pragma once

// Raft message types as plain structs. The consensus core speaks only these;
// the gRPC layer (src/server/grpc_transport.*, raft_service.*) converts them
// to/from the protobuf wire format in proto/raft.proto. Keeping the core
// independent of the RPC stack makes it unit-testable with an in-process
// transport that can drop, delay and partition messages deterministically.

#include <cstdint>
#include <string>
#include <vector>

namespace minietcd {
namespace raft {

struct LogEntry {
  uint64_t term = 0;
  uint64_t index = 0;
  std::string data;  // serialized Command; empty = leader no-op

  size_t ByteSize() const { return data.size() + 16; }
};

struct RequestVoteReq {
  uint64_t term = 0;
  uint32_t candidate_id = 0;
  uint64_t last_log_index = 0;
  uint64_t last_log_term = 0;
  bool pre_vote = false;
};

struct RequestVoteResp {
  uint64_t term = 0;
  bool vote_granted = false;
};

struct AppendEntriesReq {
  uint64_t term = 0;
  uint32_t leader_id = 0;
  uint64_t prev_log_index = 0;
  uint64_t prev_log_term = 0;
  std::vector<LogEntry> entries;
  uint64_t leader_commit = 0;
};

struct AppendEntriesResp {
  uint64_t term = 0;
  bool success = false;
  uint64_t conflict_index = 0;  // accelerated backtracking (see raft.proto)
  uint64_t conflict_term = 0;
  uint64_t match_index = 0;
};

struct InstallSnapshotReq {
  uint64_t term = 0;
  uint32_t leader_id = 0;
  uint64_t last_included_index = 0;
  uint64_t last_included_term = 0;
  uint64_t offset = 0;
  std::string data;
  bool done = false;
};

struct InstallSnapshotResp {
  uint64_t term = 0;
  uint64_t next_offset = 0;
};

}  // namespace raft
}  // namespace minietcd
