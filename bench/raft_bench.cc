// Consensus-path benchmark: a full N-node cluster (real raft, real LSM state
// machines, real fsync) with an in-process transport instead of gRPC.
// Measures the propose -> replicate -> fsync-on-quorum -> commit -> apply
// pipeline under concurrent clients; the delta between this and ycsb_bench
// is the RPC stack.
//
//   raft-bench [--nodes 5] [--ops 200000] [--clients 64] [--value-bytes 100]
//              [--no-fsync]

#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstring>
#include <future>

#include "common/env.h"
#include "raft/raft.h"
#include "server/command.h"
#include "server/kv_state_machine.h"

using namespace minietcd;
using namespace minietcd::raft;
using Clock = std::chrono::steady_clock;

namespace {

struct Net {
  std::mutex mu;
  std::map<uint32_t, Raft*> nodes;
};

class InProcTransport : public Transport {
 public:
  explicit InProcTransport(Net* net) : net_(net) {}
  bool SendRequestVote(uint32_t p, const RequestVoteReq& q, RequestVoteResp* r, int) override {
    Raft* t = Get(p);
    if (!t) return false;
    t->HandleRequestVote(q, r);
    return true;
  }
  bool SendAppendEntries(uint32_t p, const AppendEntriesReq& q, AppendEntriesResp* r,
                         int) override {
    Raft* t = Get(p);
    if (!t) return false;
    t->HandleAppendEntries(q, r);
    return true;
  }
  bool SendInstallSnapshot(uint32_t p, const InstallSnapshotReq& q, InstallSnapshotResp* r,
                           int) override {
    Raft* t = Get(p);
    if (!t) return false;
    t->HandleInstallSnapshot(q, r);
    return true;
  }

 private:
  Raft* Get(uint32_t id) {
    std::lock_guard<std::mutex> l(net_->mu);
    auto it = net_->nodes.find(id);
    return it == net_->nodes.end() ? nullptr : it->second;
  }
  Net* net_;
};

}  // namespace

int main(int argc, char** argv) {
  int nodes = 5, clients = 64;
  uint64_t ops = 200000;
  size_t value_bytes = 100;
  bool fsync = true;
  for (int i = 1; i < argc; i++) {
    auto next = [&] { return argv[++i]; };
    if (!strcmp(argv[i], "--nodes")) nodes = atoi(next());
    else if (!strcmp(argv[i], "--ops")) ops = strtoull(next(), nullptr, 10);
    else if (!strcmp(argv[i], "--clients")) clients = atoi(next());
    else if (!strcmp(argv[i], "--value-bytes")) value_bytes = strtoull(next(), nullptr, 10);
    else if (!strcmp(argv[i], "--no-fsync")) fsync = false;
  }

  std::string base = "./bench-raft";
  env::RemoveDirRecursive(base);
  Net net;
  std::vector<PeerInfo> peers;
  for (int i = 1; i <= nodes; i++)
    peers.push_back({static_cast<uint32_t>(i), "inproc", "inproc"});

  std::vector<std::unique_ptr<KvStateMachine>> sms;
  std::vector<std::unique_ptr<InProcTransport>> transports;
  std::vector<std::unique_ptr<Raft>> rafts;

  for (int i = 1; i <= nodes; i++) {
    std::string dir = base + "/n" + std::to_string(i);
    auto sm = std::make_unique<KvStateMachine>(dir, DBOptions{});
    if (!sm->Open().ok()) return 1;
    auto tr = std::make_unique<InProcTransport>(&net);

    RaftOptions ropts;
    ropts.id = i;
    ropts.peers = peers;
    ropts.data_dir = dir;
    ropts.fsync = fsync;
    ropts.heartbeat_ms = 50;

    StateMachineHooks hooks;
    KvStateMachine* smp = sm.get();
    hooks.apply = [smp](const std::vector<LogEntry>& es) { return smp->ApplyBatch(es); };
    hooks.save_snapshot = [smp](uint64_t idx, const std::string& d) {
      return smp->SaveSnapshot(idx, d);
    };
    hooks.load_snapshot = [smp](const std::string& f, uint64_t idx) {
      return smp->LoadSnapshot(f, idx);
    };
    hooks.applied_index = [smp] { return smp->AppliedIndex(); };

    auto r = std::make_unique<Raft>(ropts, tr.get(), hooks);
    if (!r->Start().ok()) return 1;
    {
      std::lock_guard<std::mutex> l(net.mu);
      net.nodes[i] = r.get();
    }
    sms.push_back(std::move(sm));
    transports.push_back(std::move(tr));
    rafts.push_back(std::move(r));
  }

  // Wait for a leader.
  Raft* leader = nullptr;
  while (!leader) {
    for (auto& r : rafts)
      if (r->IsLeader()) leader = r.get();
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }

  printf("raft-bench: %d nodes, %d concurrent clients, %" PRIu64 " ops, %zuB values, fsync=%s\n",
         nodes, clients, ops, value_bytes, fsync ? "on" : "off");

  std::atomic<uint64_t> next_op{0}, errors{0};
  std::string value(value_bytes, 'x');
  auto t0 = Clock::now();

  auto worker = [&](int tid) {
    // Each client keeps one proposal in flight (like one gRPC handler
    // thread); throughput comes from the leader batching across clients.
    uint64_t client_id = 0x1000 + tid;
    uint64_t seq = 0;
    while (true) {
      uint64_t i = next_op.fetch_add(1);
      if (i >= ops) break;
      Command c;
      c.op = Command::kPut;
      c.key = "user" + std::to_string(i % 100000);
      c.value = value;
      c.client_id = client_id;
      c.seq = ++seq;
      auto fut = leader->Propose(c.Encode());
      if (fut.wait_for(std::chrono::seconds(10)) != std::future_status::ready ||
          fut.get().err != ProposeErr::kOk)
        errors++;
    }
  };
  std::vector<std::thread> threads;
  for (int t = 0; t < clients; t++) threads.emplace_back(worker, t);
  for (auto& t : threads) t.join();
  double secs = std::chrono::duration<double>(Clock::now() - t0).count();

  printf("committed+applied %" PRIu64 " writes in %.2fs -> %.0f writes/s (errors=%" PRIu64 ")\n",
         ops, secs, ops / secs, errors.load());
  auto info = leader->GetInfo();
  printf("leader: term=%" PRIu64 " commit=%" PRIu64 " applied=%" PRIu64 " snap=%" PRIu64 "\n",
         info.term, info.commit_index, info.applied_index, info.snapshot_index);

  for (auto& r : rafts) r->Shutdown();
  return errors.load() > 0 ? 1 : 0;
}
