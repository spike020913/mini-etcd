#pragma once

// Transport abstraction between raft peers. Two implementations:
//   - GrpcTransport (src/server/grpc_transport.*): production, over gRPC.
//   - ChaosTransport (tests/raft_test.cc): in-process, with per-link drop /
//     delay / partition switches for deterministic fault-injection tests.
//
// Calls are synchronous; raft invokes them from per-peer replicator threads
// and short-lived election threads, so a slow peer never blocks the others.

#include <cstdint>

#include "raft/messages.h"

namespace minietcd {
namespace raft {

class Transport {
 public:
  virtual ~Transport() = default;
  // Return false on transport failure (peer down / timeout / dropped).
  virtual bool SendRequestVote(uint32_t peer, const RequestVoteReq& req, RequestVoteResp* resp,
                               int timeout_ms) = 0;
  virtual bool SendAppendEntries(uint32_t peer, const AppendEntriesReq& req,
                                 AppendEntriesResp* resp, int timeout_ms) = 0;
  virtual bool SendInstallSnapshot(uint32_t peer, const InstallSnapshotReq& req,
                                   InstallSnapshotResp* resp, int timeout_ms) = 0;
};

}  // namespace raft
}  // namespace minietcd
