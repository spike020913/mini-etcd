#pragma once

// Production Transport: raft messages over gRPC. One lazily-created channel
// + stub per peer, reused across calls (HTTP/2 multiplexing); per-RPC
// deadlines come from the raft core.

#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "raft/transport.h"

namespace minietcd {

class GrpcTransport : public raft::Transport {
 public:
  // peer id -> raft address ("host:port")
  explicit GrpcTransport(std::map<uint32_t, std::string> peer_addrs);
  ~GrpcTransport() override;

  bool SendRequestVote(uint32_t peer, const raft::RequestVoteReq& req,
                       raft::RequestVoteResp* resp, int timeout_ms) override;
  bool SendAppendEntries(uint32_t peer, const raft::AppendEntriesReq& req,
                         raft::AppendEntriesResp* resp, int timeout_ms) override;
  bool SendInstallSnapshot(uint32_t peer, const raft::InstallSnapshotReq& req,
                           raft::InstallSnapshotResp* resp, int timeout_ms) override;

 private:
  struct PeerConn;
  PeerConn* Conn(uint32_t peer);

  std::map<uint32_t, std::string> addrs_;
  std::mutex mu_;
  std::map<uint32_t, std::unique_ptr<PeerConn>> conns_;
};

}  // namespace minietcd
