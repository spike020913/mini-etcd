#pragma once

// One mini-etcd node: LSM state machine + raft core + two gRPC servers
// (client API on client_addr, raft peer RPC on raft_addr), mirroring etcd's
// 2379/2380 split.

#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "raft/raft.h"
#include "server/grpc_transport.h"
#include "server/kv_state_machine.h"
#include "storage/db.h"

namespace grpc {
class Server;
class Service;
}  // namespace grpc

namespace minietcd {

struct NodeOptions {
  uint32_t id = 0;
  std::vector<raft::PeerInfo> peers;  // full cluster, including self
  std::string data_dir;

  int election_timeout_min_ms = 300;
  int election_timeout_max_ms = 600;
  int heartbeat_ms = 100;
  uint64_t snapshot_threshold_entries = 50000;
  bool raft_fsync = true;
  int propose_timeout_ms = 5000;

  DBOptions db;
};

class Node {
 public:
  explicit Node(NodeOptions opts);
  ~Node();

  Status Start();
  void Shutdown();

  raft::Raft* raft() { return raft_.get(); }
  KvStateMachine* sm() { return sm_.get(); }
  const NodeOptions& options() const { return opts_; }
  std::string ClientAddrOf(uint32_t id) const;

 private:
  NodeOptions opts_;
  std::unique_ptr<KvStateMachine> sm_;
  std::unique_ptr<GrpcTransport> transport_;
  std::unique_ptr<raft::Raft> raft_;

  std::unique_ptr<grpc::Service> raft_service_, kv_service_;
  std::unique_ptr<grpc::Server> raft_server_, client_server_;
  bool started_ = false;
};

}  // namespace minietcd
