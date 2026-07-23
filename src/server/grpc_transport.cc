#include "server/grpc_transport.h"

#include <grpcpp/grpcpp.h>

#include <chrono>

#include "raft.grpc.pb.h"

namespace minietcd {

struct GrpcTransport::PeerConn {
  std::shared_ptr<grpc::Channel> channel;
  std::unique_ptr<raftpb::RaftService::Stub> stub;
};

GrpcTransport::GrpcTransport(std::map<uint32_t, std::string> peer_addrs)
    : addrs_(std::move(peer_addrs)) {}

GrpcTransport::~GrpcTransport() = default;

GrpcTransport::PeerConn* GrpcTransport::Conn(uint32_t peer) {
  std::lock_guard<std::mutex> l(mu_);
  auto it = conns_.find(peer);
  if (it != conns_.end()) return it->second.get();
  auto addr_it = addrs_.find(peer);
  if (addr_it == addrs_.end()) return nullptr;
  auto conn = std::make_unique<PeerConn>();
  grpc::ChannelArguments args;
  // Keep reconnect backoff short: raft's own retry cadence (heartbeat
  // interval) should dominate, not the channel's exponential backoff.
  args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
  args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
  args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 100);
  conn->channel =
      grpc::CreateCustomChannel(addr_it->second, grpc::InsecureChannelCredentials(), args);
  conn->stub = raftpb::RaftService::NewStub(conn->channel);
  PeerConn* raw = conn.get();
  conns_[peer] = std::move(conn);
  return raw;
}

namespace {

std::chrono::system_clock::time_point Deadline(int timeout_ms) {
  return std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms);
}

}  // namespace

bool GrpcTransport::SendRequestVote(uint32_t peer, const raft::RequestVoteReq& req,
                                    raft::RequestVoteResp* resp, int timeout_ms) {
  PeerConn* c = Conn(peer);
  if (!c) return false;
  raftpb::RequestVoteRequest preq;
  preq.set_term(req.term);
  preq.set_candidate_id(req.candidate_id);
  preq.set_last_log_index(req.last_log_index);
  preq.set_last_log_term(req.last_log_term);
  preq.set_pre_vote(req.pre_vote);

  grpc::ClientContext ctx;
  ctx.set_deadline(Deadline(timeout_ms));
  raftpb::RequestVoteResponse presp;
  if (!c->stub->RequestVote(&ctx, preq, &presp).ok()) return false;
  resp->term = presp.term();
  resp->vote_granted = presp.vote_granted();
  return true;
}

bool GrpcTransport::SendAppendEntries(uint32_t peer, const raft::AppendEntriesReq& req,
                                      raft::AppendEntriesResp* resp, int timeout_ms) {
  PeerConn* c = Conn(peer);
  if (!c) return false;
  raftpb::AppendEntriesRequest preq;
  preq.set_term(req.term);
  preq.set_leader_id(req.leader_id);
  preq.set_prev_log_index(req.prev_log_index);
  preq.set_prev_log_term(req.prev_log_term);
  preq.set_leader_commit(req.leader_commit);
  for (const auto& e : req.entries) {
    auto* pe = preq.add_entries();
    pe->set_term(e.term);
    pe->set_index(e.index);
    pe->set_data(e.data);
  }

  grpc::ClientContext ctx;
  ctx.set_deadline(Deadline(timeout_ms));
  raftpb::AppendEntriesResponse presp;
  if (!c->stub->AppendEntries(&ctx, preq, &presp).ok()) return false;
  resp->term = presp.term();
  resp->success = presp.success();
  resp->conflict_index = presp.conflict_index();
  resp->conflict_term = presp.conflict_term();
  resp->match_index = presp.match_index();
  return true;
}

bool GrpcTransport::SendInstallSnapshot(uint32_t peer, const raft::InstallSnapshotReq& req,
                                        raft::InstallSnapshotResp* resp, int timeout_ms) {
  PeerConn* c = Conn(peer);
  if (!c) return false;
  raftpb::InstallSnapshotRequest preq;
  preq.set_term(req.term);
  preq.set_leader_id(req.leader_id);
  preq.set_last_included_index(req.last_included_index);
  preq.set_last_included_term(req.last_included_term);
  preq.set_offset(req.offset);
  preq.set_data(req.data);
  preq.set_done(req.done);

  grpc::ClientContext ctx;
  ctx.set_deadline(Deadline(timeout_ms));
  raftpb::InstallSnapshotResponse presp;
  if (!c->stub->InstallSnapshot(&ctx, preq, &presp).ok()) return false;
  resp->term = presp.term();
  resp->next_offset = presp.next_offset();
  return true;
}

}  // namespace minietcd
