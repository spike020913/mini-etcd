// Raft integration tests with deterministic fault injection.
//
// Nodes run the REAL stack (raft core + LSM-backed state machine on disk);
// only the network is simulated: ChaosTransport routes RPCs directly to peer
// handlers and can cut links per direction to create partitions, crashes are
// full node teardowns (threads joined, files closed) followed by recovery
// from disk. This covers: elections, replication, failover, partitioned
// leader step-down + uncommitted-entry rollback, PreVote term stability,
// snapshot install for lagging followers, client retry dedup, linearizable
// read barriers, and whole-cluster restart.

#include <atomic>
#include <set>

#include "raft/raft.h"
#include "server/command.h"
#include "server/kv_state_machine.h"
#include "tests/test_util.h"

using namespace minietcd;
using namespace minietcd::raft;

namespace {

std::string Keyed(int i) {
  char b[32];
  snprintf(b, sizeof(b), "key-%05d", i);
  return b;
}

// ---------------------------------------------------------------------------
// In-process chaos network
// ---------------------------------------------------------------------------

struct Net {
  std::mutex mu;
  std::map<uint32_t, std::shared_ptr<Raft>> nodes;
  std::set<std::pair<uint32_t, uint32_t>> cut;  // directed severed links

  std::shared_ptr<Raft> Lookup(uint32_t id) {
    std::lock_guard<std::mutex> l(mu);
    auto it = nodes.find(id);
    return it == nodes.end() ? nullptr : it->second;
  }
  bool IsCut(uint32_t a, uint32_t b) {
    std::lock_guard<std::mutex> l(mu);
    return cut.count({a, b}) > 0;
  }
  void CutBoth(uint32_t a, uint32_t b) {
    std::lock_guard<std::mutex> l(mu);
    cut.insert({a, b});
    cut.insert({b, a});
  }
  void HealAll() {
    std::lock_guard<std::mutex> l(mu);
    cut.clear();
  }
  // Isolate `id` from everyone.
  void Isolate(uint32_t id, const std::vector<uint32_t>& all) {
    for (uint32_t other : all)
      if (other != id) CutBoth(id, other);
  }
};

class ChaosTransport : public Transport {
 public:
  ChaosTransport(std::shared_ptr<Net> net, uint32_t self) : net_(std::move(net)), self_(self) {}

  template <typename Req, typename Resp, typename Fn>
  bool Call(uint32_t peer, const Req& req, Resp* resp, Fn&& fn) {
    if (net_->IsCut(self_, peer)) return false;  // request dropped
    auto target = net_->Lookup(peer);
    if (!target) return false;  // peer down
    fn(target.get(), req, resp);
    if (net_->IsCut(peer, self_)) return false;  // response dropped
    return true;
  }

  bool SendRequestVote(uint32_t peer, const RequestVoteReq& req, RequestVoteResp* resp,
                       int) override {
    return Call(peer, req, resp, [](Raft* r, const RequestVoteReq& rq, RequestVoteResp* rs) {
      r->HandleRequestVote(rq, rs);
    });
  }
  bool SendAppendEntries(uint32_t peer, const AppendEntriesReq& req, AppendEntriesResp* resp,
                         int) override {
    return Call(peer, req, resp, [](Raft* r, const AppendEntriesReq& rq, AppendEntriesResp* rs) {
      r->HandleAppendEntries(rq, rs);
    });
  }
  bool SendInstallSnapshot(uint32_t peer, const InstallSnapshotReq& req,
                           InstallSnapshotResp* resp, int) override {
    return Call(peer, req, resp,
                [](Raft* r, const InstallSnapshotReq& rq, InstallSnapshotResp* rs) {
                  r->HandleInstallSnapshot(rq, rs);
                });
  }

 private:
  std::shared_ptr<Net> net_;
  uint32_t self_;
};

// ---------------------------------------------------------------------------
// Test cluster
// ---------------------------------------------------------------------------

struct TestNode {
  uint32_t id = 0;
  std::string dir;
  std::shared_ptr<Net> net;
  std::vector<PeerInfo> peers;
  uint64_t snapshot_threshold = 100000;

  std::unique_ptr<KvStateMachine> sm;
  std::unique_ptr<ChaosTransport> transport;
  std::shared_ptr<Raft> raft;

  void Start() {
    DBOptions dopts;
    dopts.memtable_bytes = 256 << 10;
    sm = std::make_unique<KvStateMachine>(dir, dopts);
    ASSERT_OK(sm->Open());
    transport = std::make_unique<ChaosTransport>(net, id);

    RaftOptions ropts;
    ropts.id = id;
    ropts.peers = peers;
    ropts.data_dir = dir;
    ropts.election_timeout_min_ms = 100;
    ropts.election_timeout_max_ms = 200;
    ropts.heartbeat_ms = 30;
    ropts.rpc_timeout_ms = 200;
    ropts.tick_ms = 5;
    ropts.snapshot_threshold_entries = snapshot_threshold;
    ropts.max_entries_per_append = 64;

    StateMachineHooks hooks;
    KvStateMachine* smp = sm.get();
    hooks.apply = [smp](const std::vector<LogEntry>& es) { return smp->ApplyBatch(es); };
    hooks.save_snapshot = [smp](uint64_t idx, const std::string& dest) {
      return smp->SaveSnapshot(idx, dest);
    };
    hooks.load_snapshot = [smp](const std::string& file, uint64_t idx) {
      return smp->LoadSnapshot(file, idx);
    };
    hooks.applied_index = [smp] { return smp->AppliedIndex(); };

    raft = std::make_shared<Raft>(ropts, transport.get(), hooks);
    ASSERT_OK(raft->Start());
    std::lock_guard<std::mutex> l(net->mu);
    net->nodes[id] = raft;
  }

  void Stop() {  // full crash: threads joined, files closed
    {
      std::lock_guard<std::mutex> l(net->mu);
      net->nodes.erase(id);
    }
    if (raft) raft->Shutdown();
    raft.reset();
    sm.reset();
    transport.reset();
  }

  bool Running() const { return raft != nullptr; }
};

struct Cluster {
  std::shared_ptr<Net> net = std::make_shared<Net>();
  std::vector<std::unique_ptr<TestNode>> nodes;
  std::vector<uint32_t> ids;

  explicit Cluster(int n, const std::string& name, uint64_t snap_threshold = 100000) {
    std::string base = testing_internal::TempDir(name);
    std::vector<PeerInfo> peers;
    for (int i = 1; i <= n; i++)
      peers.push_back({static_cast<uint32_t>(i), "inproc", "client-" + std::to_string(i)});
    for (int i = 1; i <= n; i++) {
      auto node = std::make_unique<TestNode>();
      node->id = i;
      node->dir = base + "/n" + std::to_string(i);
      node->net = net;
      node->peers = peers;
      node->snapshot_threshold = snap_threshold;
      node->Start();
      ids.push_back(i);
      nodes.push_back(std::move(node));
    }
  }
  ~Cluster() {
    for (auto& n : nodes)
      if (n->Running()) n->Stop();
  }

  TestNode* Get(uint32_t id) { return nodes[id - 1].get(); }

  // The unique live leader, or nullptr.
  TestNode* Leader() {
    TestNode* leader = nullptr;
    for (auto& n : nodes) {
      if (n->Running() && n->raft->IsLeader()) {
        if (leader != nullptr) return nullptr;  // split brain: fail loudly
        leader = n.get();
      }
    }
    return leader;
  }

  TestNode* WaitLeader(int timeout_ms = 5000) {
    TestNode* l = nullptr;
    testing_internal::WaitFor([&] { return (l = Leader()) != nullptr; }, timeout_ms);
    ASSERT_TRUE(l != nullptr);
    return l;
  }

  ApplyResult Put(TestNode* n, const std::string& k, const std::string& v, uint64_t client = 0,
                  uint64_t seq = 0) {
    Command c;
    c.op = Command::kPut;
    c.key = k;
    c.value = v;
    c.client_id = client;
    c.seq = seq;
    auto fut = n->raft->Propose(c.Encode());
    if (fut.wait_for(std::chrono::seconds(5)) != std::future_status::ready)
      return {ProposeErr::kTimeout, "", 0};
    return fut.get();
  }

  // Waits until every running node's state machine sees k == v.
  void WaitAllHave(const std::string& k, const std::string& v, int timeout_ms = 5000) {
    bool ok = testing_internal::WaitFor(
        [&] {
          for (auto& n : nodes) {
            if (!n->Running()) continue;
            std::string got;
            if (!n->sm->Get(k, &got).ok() || got != v) return false;
          }
          return true;
        },
        timeout_ms);
    ASSERT_TRUE(ok);
  }
};

}  // namespace

// ---------------------------------------------------------------------------

TEST(ElectsSingleLeader) {
  Cluster c(3, "raft-elect");
  TestNode* l = c.WaitLeader();
  ASSERT_TRUE(l != nullptr);
  // Exactly one leader, and every node agrees on the term's leader.
  bool ok = testing_internal::WaitFor(
      [&] {
        for (auto& n : c.nodes)
          if (n->raft->GetInfo().leader_id != l->id) return false;
        return true;
      },
      3000);
  ASSERT_TRUE(ok);
}

TEST(ReplicatesToAllNodes) {
  Cluster c(3, "raft-repl");
  TestNode* l = c.WaitLeader();
  auto r = c.Put(l, "hello", "world");
  ASSERT_TRUE(r.err == ProposeErr::kOk);
  c.WaitAllHave("hello", "world");
}

TEST(FollowerRejectsProposalsWithLeaderHint) {
  Cluster c(3, "raft-hint");
  TestNode* l = c.WaitLeader();
  // Wait until followers know the leader, then propose on a follower.
  for (auto& n : c.nodes) {
    if (n.get() == l) continue;
    bool ok = testing_internal::WaitFor(
        [&] { return n->raft->GetInfo().leader_id == l->id; }, 3000);
    ASSERT_TRUE(ok);
    auto r = c.Put(n.get(), "x", "y");
    ASSERT_TRUE(r.err == ProposeErr::kNotLeader);
    ASSERT_EQ(r.leader_hint, l->id);
  }
}

TEST(LeaderCrashFailover) {
  Cluster c(3, "raft-failover");
  TestNode* l1 = c.WaitLeader();
  ASSERT_TRUE(c.Put(l1, "k1", "v1").err == ProposeErr::kOk);
  c.WaitAllHave("k1", "v1");

  uint32_t old_id = l1->id;
  l1->Stop();  // crash the leader

  TestNode* l2 = c.WaitLeader();
  ASSERT_TRUE(l2->id != old_id);
  ASSERT_TRUE(c.Put(l2, "k2", "v2").err == ProposeErr::kOk);

  // Restart the crashed node: it recovers from disk and catches up.
  c.Get(old_id)->Start();
  c.WaitAllHave("k1", "v1");
  c.WaitAllHave("k2", "v2");
  bool ok = testing_internal::WaitFor(
      [&] { return !c.Get(old_id)->raft->IsLeader(); }, 1000);
  ASSERT_TRUE(ok);
}

TEST(PartitionedLeaderStepsDownAndDiscardsUncommitted) {
  Cluster c(5, "raft-partition");
  TestNode* l1 = c.WaitLeader();
  ASSERT_TRUE(c.Put(l1, "base", "1").err == ProposeErr::kOk);
  c.WaitAllHave("base", "1");

  // Cut the leader off from everyone, then propose into the minority side.
  c.net->Isolate(l1->id, c.ids);
  Command orphan;
  orphan.op = Command::kPut;
  orphan.key = "orphan";
  orphan.value = "should-never-commit";
  auto orphan_fut = l1->raft->Propose(orphan.Encode());

  // Majority side elects a fresh leader and keeps committing.
  TestNode* l2 = nullptr;
  bool ok = testing_internal::WaitFor(
      [&] {
        for (auto& n : c.nodes) {
          if (n->id != l1->id && n->raft->IsLeader()) {
            l2 = n.get();
            return true;
          }
        }
        return false;
      },
      5000);
  ASSERT_TRUE(ok);
  ASSERT_TRUE(c.Put(l2, "k", "from-majority").err == ProposeErr::kOk);

  // CheckQuorum: the isolated leader must step down by itself, failing the
  // orphan proposal instead of hanging forever.
  ok = testing_internal::WaitFor([&] { return !l1->raft->IsLeader(); }, 5000);
  ASSERT_TRUE(ok);
  ASSERT_TRUE(orphan_fut.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  ASSERT_TRUE(orphan_fut.get().err != ProposeErr::kOk);

  // Heal: the old leader truncates the orphan entry and converges.
  c.net->HealAll();
  c.WaitAllHave("k", "from-majority");
  std::string v;
  ok = testing_internal::WaitFor(
      [&] { return l1->sm->Get("orphan", &v).IsNotFound(); }, 5000);
  ASSERT_TRUE(ok);  // uncommitted entry rolled back everywhere
}

TEST(PreVotePreventsTermInflation) {
  Cluster c(3, "raft-prevote");
  TestNode* l = c.WaitLeader();
  ASSERT_TRUE(c.Put(l, "a", "1").err == ProposeErr::kOk);
  uint64_t term_before = l->raft->GetInfo().term;

  // Isolate a follower long enough for many election timeouts.
  TestNode* f = nullptr;
  for (auto& n : c.nodes)
    if (n.get() != l) f = n.get();
  c.net->Isolate(f->id, c.ids);
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  c.net->HealAll();

  // Without PreVote the rejoining node's inflated term would depose the
  // leader; with it, leadership and term are unchanged.
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  ASSERT_TRUE(l->raft->IsLeader());
  ASSERT_EQ(l->raft->GetInfo().term, term_before);
  ASSERT_TRUE(c.Put(l, "b", "2").err == ProposeErr::kOk);
  c.WaitAllHave("b", "2");
}

TEST(SnapshotBringsLaggingFollowerUp) {
  Cluster c(3, "raft-snap", /*snap_threshold=*/150);
  TestNode* l = c.WaitLeader();

  TestNode* lag = nullptr;
  for (auto& n : c.nodes)
    if (n.get() != l) lag = n.get();
  c.net->Isolate(lag->id, c.ids);

  // Write enough to trigger snapshot + log compaction past the lagging
  // follower's position.
  for (int i = 0; i < 600; i++) {
    ASSERT_TRUE(c.Put(l, Keyed(i), "v" + std::to_string(i)).err == ProposeErr::kOk);
  }
  bool ok = testing_internal::WaitFor(
      [&] { return l->raft->GetInfo().snapshot_index > 200; }, 10000);
  ASSERT_TRUE(ok);  // leader compacted its log

  c.net->HealAll();
  // The follower can only catch up via InstallSnapshot now.
  ok = testing_internal::WaitFor(
      [&] {
        auto info = lag->raft->GetInfo();
        return info.applied_index >= l->raft->GetInfo().applied_index &&
               info.snapshot_index > 0;
      },
      15000);
  ASSERT_TRUE(ok);
  std::string v;
  for (int i : {0, 300, 599}) {
    ASSERT_OK(lag->sm->Get(Keyed(i), &v));
    ASSERT_EQ(v, "v" + std::to_string(i));
  }
}

TEST(ClientRetryIsDeduplicated) {
  Cluster c(3, "raft-dedup");
  TestNode* l = c.WaitLeader();
  const uint64_t client = 0xabcdef;

  ASSERT_TRUE(c.Put(l, "x", "A", client, /*seq=*/1).err == ProposeErr::kOk);
  ASSERT_TRUE(c.Put(l, "x", "B", client, /*seq=*/2).err == ProposeErr::kOk);
  // A duplicate of seq=1 arrives late (client retry after a timeout): it
  // must NOT re-execute and roll x back to "A".
  auto r = c.Put(l, "x", "A", client, /*seq=*/1);
  ASSERT_TRUE(r.err == ProposeErr::kOk);
  std::string v;
  ASSERT_OK(l->sm->Get("x", &v));
  ASSERT_EQ(v, "B");
}

TEST(LinearizableReadBarrier) {
  Cluster c(3, "raft-readidx");
  TestNode* l = c.WaitLeader();
  ASSERT_TRUE(c.Put(l, "r", "1").err == ProposeErr::kOk);

  auto fut = l->raft->ReadBarrier();
  ASSERT_TRUE(fut.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
  ASSERT_TRUE(fut.get().err == ProposeErr::kOk);
  std::string v;
  ASSERT_OK(l->sm->Get("r", &v));
  ASSERT_EQ(v, "1");

  // Barriers on a follower must redirect, never serve a (possibly stale) read.
  for (auto& n : c.nodes) {
    if (n.get() == l) continue;
    auto f2 = n->raft->ReadBarrier();
    ASSERT_TRUE(f2.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
    ASSERT_TRUE(f2.get().err == ProposeErr::kNotLeader);
  }
}

TEST(FullClusterRestartRecoversState) {
  std::vector<std::string> dirs;
  {
    Cluster c(3, "raft-restart");
    TestNode* l = c.WaitLeader();
    for (int i = 0; i < 100; i++)
      ASSERT_TRUE(c.Put(l, Keyed(i), std::to_string(i)).err == ProposeErr::kOk);
    c.WaitAllHave(Keyed(99), "99");
    for (auto& n : c.nodes) n->Stop();
    for (auto& n : c.nodes) n->Start();
    TestNode* l2 = c.WaitLeader();
    std::string v;
    for (int i : {0, 50, 99}) {
      ASSERT_OK(l2->sm->Get(Keyed(i), &v));
      ASSERT_EQ(v, std::to_string(i));
    }
    ASSERT_TRUE(c.Put(l2, "after-restart", "yes").err == ProposeErr::kOk);
    c.WaitAllHave("after-restart", "yes");
  }
}

RUN_ALL_TESTS_MAIN()
