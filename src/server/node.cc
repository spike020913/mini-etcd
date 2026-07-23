#include "server/node.h"

#include <grpcpp/grpcpp.h>

#include <chrono>

#include "common/logging.h"
#include "kv.grpc.pb.h"
#include "raft.grpc.pb.h"
#include "server/command.h"

namespace minietcd {

using grpc::ServerContext;

// ---------------------------------------------------------------------------
// Raft peer RPC service: pb <-> struct conversion, then straight into the
// consensus core's handlers.
// ---------------------------------------------------------------------------

class RaftServiceImpl final : public raftpb::RaftService::Service {
 public:
  explicit RaftServiceImpl(raft::Raft* raft) : raft_(raft) {}

  grpc::Status RequestVote(ServerContext*, const raftpb::RequestVoteRequest* req,
                           raftpb::RequestVoteResponse* resp) override {
    raft::RequestVoteReq r;
    r.term = req->term();
    r.candidate_id = req->candidate_id();
    r.last_log_index = req->last_log_index();
    r.last_log_term = req->last_log_term();
    r.pre_vote = req->pre_vote();
    raft::RequestVoteResp out;
    raft_->HandleRequestVote(r, &out);
    resp->set_term(out.term);
    resp->set_vote_granted(out.vote_granted);
    return grpc::Status::OK;
  }

  grpc::Status AppendEntries(ServerContext*, const raftpb::AppendEntriesRequest* req,
                             raftpb::AppendEntriesResponse* resp) override {
    raft::AppendEntriesReq r;
    r.term = req->term();
    r.leader_id = req->leader_id();
    r.prev_log_index = req->prev_log_index();
    r.prev_log_term = req->prev_log_term();
    r.leader_commit = req->leader_commit();
    r.entries.reserve(req->entries_size());
    for (const auto& pe : req->entries()) {
      raft::LogEntry e;
      e.term = pe.term();
      e.index = pe.index();
      e.data = pe.data();
      r.entries.push_back(std::move(e));
    }
    raft::AppendEntriesResp out;
    raft_->HandleAppendEntries(r, &out);
    resp->set_term(out.term);
    resp->set_success(out.success);
    resp->set_conflict_index(out.conflict_index);
    resp->set_conflict_term(out.conflict_term);
    resp->set_match_index(out.match_index);
    return grpc::Status::OK;
  }

  grpc::Status InstallSnapshot(ServerContext*, const raftpb::InstallSnapshotRequest* req,
                               raftpb::InstallSnapshotResponse* resp) override {
    raft::InstallSnapshotReq r;
    r.term = req->term();
    r.leader_id = req->leader_id();
    r.last_included_index = req->last_included_index();
    r.last_included_term = req->last_included_term();
    r.offset = req->offset();
    r.data = req->data();
    r.done = req->done();
    raft::InstallSnapshotResp out;
    raft_->HandleInstallSnapshot(r, &out);
    resp->set_term(out.term);
    resp->set_next_offset(out.next_offset);
    return grpc::Status::OK;
  }

 private:
  raft::Raft* raft_;
};

// ---------------------------------------------------------------------------
// Client-facing KV service
// ---------------------------------------------------------------------------

class KvServiceImpl final : public KV::Service {
 public:
  explicit KvServiceImpl(Node* node) : node_(node) {}

  grpc::Status Put(ServerContext*, const PutRequest* req, PutResponse* resp) override {
    Command c;
    c.op = Command::kPut;
    c.key = req->key();
    c.value = req->value();
    c.client_id = req->client_id();
    c.seq = req->seq();
    ProposeAndFill(c, resp->mutable_error());
    return grpc::Status::OK;
  }

  grpc::Status Delete(ServerContext*, const DeleteRequest* req, DeleteResponse* resp) override {
    Command c;
    c.op = Command::kDelete;
    c.key = req->key();
    c.client_id = req->client_id();
    c.seq = req->seq();
    ProposeAndFill(c, resp->mutable_error());
    return grpc::Status::OK;
  }

  grpc::Status Get(ServerContext*, const GetRequest* req, GetResponse* resp) override {
    if (req->mode() == LINEARIZABLE && !Barrier(resp->mutable_error())) return grpc::Status::OK;
    std::string value;
    // NB: qualified: this class has a method named Status (the RPC).
    minietcd::Status s = node_->sm()->Get(req->key(), &value);
    if (s.ok()) {
      resp->set_found(true);
      resp->set_value(std::move(value));
    } else if (s.IsNotFound()) {
      resp->set_found(false);
    } else {
      Fill(resp->mutable_error(), ErrorInfo::INTERNAL, s.ToString());
    }
    return grpc::Status::OK;
  }

  grpc::Status Range(ServerContext*, const RangeRequest* req, RangeResponse* resp) override {
    if (req->mode() == LINEARIZABLE && !Barrier(resp->mutable_error())) return grpc::Status::OK;
    std::vector<std::pair<std::string, std::string>> out;
    bool more = false;
    minietcd::Status s = node_->sm()->Range(req->start(), req->end(), req->limit(), &out, &more);
    if (!s.ok()) {
      Fill(resp->mutable_error(), ErrorInfo::INTERNAL, s.ToString());
      return grpc::Status::OK;
    }
    for (auto& kv : out) {
      auto* pkv = resp->add_kvs();
      pkv->set_key(std::move(kv.first));
      pkv->set_value(std::move(kv.second));
    }
    resp->set_more(more);
    return grpc::Status::OK;
  }

  grpc::Status Status(ServerContext*, const StatusRequest*, StatusResponse* resp) override {
    auto info = node_->raft()->GetInfo();
    resp->set_id(node_->options().id);
    resp->set_role(raft::Raft::RoleName(info.role));
    resp->set_term(info.term);
    resp->set_leader_id(info.leader_id);
    resp->set_leader_addr(info.leader_client_addr);
    resp->set_commit_index(info.commit_index);
    resp->set_applied_index(info.applied_index);
    resp->set_last_log_index(info.last_log_index);
    resp->set_snapshot_index(info.snapshot_index);
    resp->set_raft_log_entries(info.log_entries);
    resp->set_storage_stats(node_->sm()->StatsString());
    return grpc::Status::OK;
  }

 private:
  void Fill(ErrorInfo* err, ErrorInfo::Code code, const std::string& msg) {
    err->set_code(code);
    err->set_message(msg);
    if (code == ErrorInfo::NOT_LEADER || code == ErrorInfo::UNAVAILABLE) {
      auto info = node_->raft()->GetInfo();
      err->set_leader_id(info.leader_id);
      err->set_leader_addr(node_->ClientAddrOf(info.leader_id));
    }
  }

  void FillResult(const raft::ApplyResult& r, ErrorInfo* err) {
    switch (r.err) {
      case raft::ProposeErr::kOk:
        err->set_code(ErrorInfo::OK);
        break;
      case raft::ProposeErr::kNotLeader:
        Fill(err, ErrorInfo::NOT_LEADER, "not leader");
        if (r.leader_hint != 0) {
          err->set_leader_id(r.leader_hint);
          err->set_leader_addr(node_->ClientAddrOf(r.leader_hint));
        }
        break;
      case raft::ProposeErr::kTimeout:
        Fill(err, ErrorInfo::TIMEOUT, "proposal did not commit in time");
        break;
      case raft::ProposeErr::kShutdown:
        Fill(err, ErrorInfo::UNAVAILABLE, "node shutting down");
        break;
    }
  }

  void ProposeAndFill(const Command& c, ErrorInfo* err) {
    auto fut = node_->raft()->Propose(c.Encode());
    auto timeout = std::chrono::milliseconds(node_->options().propose_timeout_ms);
    if (fut.wait_for(timeout) != std::future_status::ready) {
      // Likely lost quorum mid-proposal: it may still commit later; the
      // client retries and session dedup makes the retry exactly-once.
      Fill(err, ErrorInfo::TIMEOUT, "proposal did not commit in time");
      return;
    }
    FillResult(fut.get(), err);
  }

  // Linearizable read gate; fills err and returns false on failure.
  bool Barrier(ErrorInfo* err) {
    auto fut = node_->raft()->ReadBarrier();
    auto timeout = std::chrono::milliseconds(node_->options().propose_timeout_ms);
    if (fut.wait_for(timeout) != std::future_status::ready) {
      Fill(err, ErrorInfo::TIMEOUT, "read barrier timed out");
      return false;
    }
    auto r = fut.get();
    if (r.err != raft::ProposeErr::kOk) {
      FillResult(r, err);
      return false;
    }
    return true;
  }

  Node* node_;
};

// ---------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------

Node::Node(NodeOptions opts) : opts_(std::move(opts)) {}

Node::~Node() { Shutdown(); }

std::string Node::ClientAddrOf(uint32_t id) const {
  for (const auto& p : opts_.peers)
    if (p.id == id) return p.client_addr;
  return "";
}

Status Node::Start() {
  sm_ = std::make_unique<KvStateMachine>(opts_.data_dir, opts_.db);
  Status s = sm_->Open();
  if (!s.ok()) return s;

  std::map<uint32_t, std::string> peer_addrs;
  std::string self_raft_addr, self_client_addr;
  for (const auto& p : opts_.peers) {
    if (p.id == opts_.id) {
      self_raft_addr = p.raft_addr;
      self_client_addr = p.client_addr;
    } else {
      peer_addrs[p.id] = p.raft_addr;
    }
  }
  if (self_raft_addr.empty())
    return Status::InvalidArgument("node id not present in --cluster list");
  transport_ = std::make_unique<GrpcTransport>(std::move(peer_addrs));

  raft::RaftOptions ropts;
  ropts.id = opts_.id;
  ropts.peers = opts_.peers;
  ropts.data_dir = opts_.data_dir;
  ropts.election_timeout_min_ms = opts_.election_timeout_min_ms;
  ropts.election_timeout_max_ms = opts_.election_timeout_max_ms;
  ropts.heartbeat_ms = opts_.heartbeat_ms;
  ropts.snapshot_threshold_entries = opts_.snapshot_threshold_entries;
  ropts.fsync = opts_.raft_fsync;

  raft::StateMachineHooks hooks;
  KvStateMachine* smp = sm_.get();
  hooks.apply = [smp](const std::vector<raft::LogEntry>& es) { return smp->ApplyBatch(es); };
  hooks.save_snapshot = [smp](uint64_t idx, const std::string& dest) {
    return smp->SaveSnapshot(idx, dest);
  };
  hooks.load_snapshot = [smp](const std::string& file, uint64_t idx) {
    return smp->LoadSnapshot(file, idx);
  };
  hooks.applied_index = [smp] { return smp->AppliedIndex(); };

  raft_ = std::make_unique<raft::Raft>(ropts, transport_.get(), hooks);
  s = raft_->Start();
  if (!s.ok()) return s;

  raft_service_ = std::make_unique<RaftServiceImpl>(raft_.get());
  kv_service_ = std::make_unique<KvServiceImpl>(this);

  grpc::ServerBuilder peer_builder;
  peer_builder.AddListeningPort(self_raft_addr, grpc::InsecureServerCredentials());
  peer_builder.RegisterService(raft_service_.get());
  raft_server_ = peer_builder.BuildAndStart();
  if (!raft_server_) return Status::IOError("failed to listen on " + self_raft_addr);

  grpc::ServerBuilder client_builder;
  client_builder.AddListeningPort(self_client_addr, grpc::InsecureServerCredentials());
  client_builder.RegisterService(kv_service_.get());
  client_server_ = client_builder.BuildAndStart();
  if (!client_server_) return Status::IOError("failed to listen on " + self_client_addr);

  started_ = true;
  MLOG_INFO("node %u serving: client=%s raft=%s data=%s", opts_.id, self_client_addr.c_str(),
            self_raft_addr.c_str(), opts_.data_dir.c_str());
  return Status::OK();
}

void Node::Shutdown() {
  if (!started_) return;
  started_ = false;
  auto deadline = std::chrono::system_clock::now() + std::chrono::seconds(2);
  if (client_server_) client_server_->Shutdown(deadline);
  if (raft_server_) raft_server_->Shutdown(deadline);
  if (raft_) raft_->Shutdown();
  if (client_server_) client_server_->Wait();
  if (raft_server_) raft_server_->Wait();
  MLOG_INFO("node %u stopped", opts_.id);
}

}  // namespace minietcd
