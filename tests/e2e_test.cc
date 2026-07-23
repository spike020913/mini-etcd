// End-to-end test over real gRPC: three full nodes (LSM + raft + servers) on
// localhost ports, a real client following leader hints, leader kill and
// recovery. Requires gRPC (built automatically when gRPC is available; the
// core raft/storage tests in raft_test.cc / storage_test.cc do not).

#include <unistd.h>

#include "client/client.h"
#include "server/node.h"
#include "tests/test_util.h"

using namespace minietcd;

namespace {

struct E2ECluster {
  std::vector<NodeOptions> opts;
  std::vector<std::unique_ptr<Node>> nodes;
  std::vector<std::string> endpoints;

  explicit E2ECluster(int n, const std::string& name) {
    std::string base = testing_internal::TempDir(name);
    int port_base = 22000 + (::getpid() % 500) * 20;  // avoid cross-run clashes
    std::vector<raft::PeerInfo> peers;
    for (int i = 1; i <= n; i++) {
      raft::PeerInfo p;
      p.id = i;
      p.client_addr = "127.0.0.1:" + std::to_string(port_base + i);
      p.raft_addr = "127.0.0.1:" + std::to_string(port_base + 10 + i);
      peers.push_back(p);
      endpoints.push_back(p.client_addr);
    }
    for (int i = 1; i <= n; i++) {
      NodeOptions o;
      o.id = i;
      o.peers = peers;
      o.data_dir = base + "/n" + std::to_string(i);
      o.election_timeout_min_ms = 150;
      o.election_timeout_max_ms = 300;
      o.heartbeat_ms = 50;
      o.propose_timeout_ms = 3000;
      opts.push_back(o);
      nodes.push_back(std::make_unique<Node>(o));
    }
    for (auto& nd : nodes) ASSERT_OK(nd->Start());
  }

  // Index (0-based) of the current leader according to Status RPCs.
  int LeaderIdx(client::Client& cli) {
    for (size_t i = 0; i < endpoints.size(); i++) {
      if (!nodes[i]) continue;
      StatusResponse s;
      if (cli.StatusOf(endpoints[i], &s) && s.role() == "leader") return static_cast<int>(i);
    }
    return -1;
  }
};

}  // namespace

TEST(EndToEndPutGetStatus) {
  E2ECluster c(3, "e2e-basic");
  client::Client cli(c.endpoints);

  ASSERT_EQ(cli.Put("greeting", "hello"), "");
  std::string v;
  bool found = false;
  ASSERT_EQ(cli.Get("greeting", &v, &found), "");
  ASSERT_TRUE(found);
  ASSERT_EQ(v, "hello");

  ASSERT_EQ(cli.Get("missing-key", &v, &found), "");
  ASSERT_FALSE(found);

  for (int i = 0; i < 50; i++)
    ASSERT_EQ(cli.Put("k" + std::to_string(i), std::to_string(i)), "");
  std::vector<std::pair<std::string, std::string>> kvs;
  bool more;
  ASSERT_EQ(cli.Range("k", "l", 10, &kvs, &more), "");
  ASSERT_EQ(kvs.size(), 10u);
  ASSERT_TRUE(more);
}

TEST(EndToEndLeaderKillFailover) {
  E2ECluster c(3, "e2e-failover");
  client::Client cli(c.endpoints);

  ASSERT_EQ(cli.Put("before", "crash"), "");
  int leader = -1;
  bool ok = testing_internal::WaitFor([&] { return (leader = c.LeaderIdx(cli)) >= 0; }, 5000);
  ASSERT_TRUE(ok);

  // Hard-stop the leader node (servers + raft threads down).
  c.nodes[leader]->Shutdown();
  c.nodes[leader].reset();

  // Writes keep working after automatic failover; the client just retries
  // and follows the new leader hint.
  ASSERT_EQ(cli.Put("after", "failover"), "");
  std::string v;
  bool found = false;
  ASSERT_EQ(cli.Get("before", &v, &found), "");
  ASSERT_TRUE(found);
  ASSERT_EQ(v, "crash");

  // Restart the crashed node from its data dir; it rejoins and catches up.
  c.nodes[leader] = std::make_unique<Node>(c.opts[leader]);
  ASSERT_OK(c.nodes[leader]->Start());
  ok = testing_internal::WaitFor(
      [&] {
        StatusResponse s;
        return cli.StatusOf(c.endpoints[leader], &s) &&
               s.applied_index() > 0 && s.role() == "follower";
      },
      5000);
  ASSERT_TRUE(ok);
}

RUN_ALL_TESTS_MAIN()
