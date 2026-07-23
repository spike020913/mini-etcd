// mini-etcd server entry point.
//
//   mini-etcd --id 1 --data-dir ./data/n1
//     --cluster "1=127.0.0.1:6001:7001,2=127.0.0.1:6002:7002,3=127.0.0.1:6003:7003"
//
// Cluster entries are id=host:client_port:raft_port. Every node gets the
// same --cluster string (static membership).

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "common/logging.h"
#include "server/node.h"

using namespace minietcd;

namespace {

volatile std::sig_atomic_t g_stop = 0;
void OnSignal(int) { g_stop = 1; }

void Usage() {
  fprintf(stderr, R"(mini-etcd: distributed KV store (raft + LSM) -- see README.md

required:
  --id N                     this node's id (must appear in --cluster)
  --cluster LIST             id=host:client_port:raft_port,...

optional:
  --data-dir DIR             default ./data/n<id>
  --election-timeout-ms N    min election timeout, max is 2x (default 300)
  --heartbeat-ms N           leader heartbeat interval (default 100)
  --snapshot-entries N       raft log compaction threshold (default 50000)
  --propose-timeout-ms N     client proposal wait (default 5000)
  --memtable-mb N            memtable size before flush (default 8)
  --wal-sync MODE            engine WAL fsync: never|always (default never;
                             the fsynced raft log is the durability source)
  --no-raft-fsync            disable raft log fsync (benchmarks only!)
  --log-level LEVEL          debug|info|warn|error (default info)
)");
}

bool ParseCluster(const std::string& s, std::vector<raft::PeerInfo>* peers) {
  size_t pos = 0;
  while (pos < s.size()) {
    size_t end = s.find(',', pos);
    if (end == std::string::npos) end = s.size();
    std::string item = s.substr(pos, end - pos);
    // id=host:client_port:raft_port
    char host[256];
    unsigned id, cport, rport;
    if (sscanf(item.c_str(), "%u=%255[^:]:%u:%u", &id, host, &cport, &rport) != 4) return false;
    raft::PeerInfo p;
    p.id = id;
    p.client_addr = std::string(host) + ":" + std::to_string(cport);
    p.raft_addr = std::string(host) + ":" + std::to_string(rport);
    peers->push_back(std::move(p));
    pos = end + 1;
  }
  return !peers->empty();
}

}  // namespace

int main(int argc, char** argv) {
  NodeOptions opts;
  std::string cluster;

  for (int i = 1; i < argc; i++) {
    auto next = [&](const char* flag) -> const char* {
      if (i + 1 >= argc) {
        fprintf(stderr, "missing value for %s\n", flag);
        exit(2);
      }
      return argv[++i];
    };
    if (!strcmp(argv[i], "--id")) {
      opts.id = atoi(next("--id"));
    } else if (!strcmp(argv[i], "--cluster")) {
      cluster = next("--cluster");
    } else if (!strcmp(argv[i], "--data-dir")) {
      opts.data_dir = next("--data-dir");
    } else if (!strcmp(argv[i], "--election-timeout-ms")) {
      opts.election_timeout_min_ms = atoi(next("--election-timeout-ms"));
      opts.election_timeout_max_ms = opts.election_timeout_min_ms * 2;
    } else if (!strcmp(argv[i], "--heartbeat-ms")) {
      opts.heartbeat_ms = atoi(next("--heartbeat-ms"));
    } else if (!strcmp(argv[i], "--snapshot-entries")) {
      opts.snapshot_threshold_entries = strtoull(next("--snapshot-entries"), nullptr, 10);
    } else if (!strcmp(argv[i], "--propose-timeout-ms")) {
      opts.propose_timeout_ms = atoi(next("--propose-timeout-ms"));
    } else if (!strcmp(argv[i], "--memtable-mb")) {
      opts.db.memtable_bytes = static_cast<size_t>(atoi(next("--memtable-mb"))) << 20;
    } else if (!strcmp(argv[i], "--wal-sync")) {
      std::string m = next("--wal-sync");
      opts.db.wal_sync =
          (m == "always") ? DBOptions::WalSync::kEveryWrite : DBOptions::WalSync::kNever;
    } else if (!strcmp(argv[i], "--no-raft-fsync")) {
      opts.raft_fsync = false;
    } else if (!strcmp(argv[i], "--log-level")) {
      std::string l = next("--log-level");
      using namespace minietcd::log_internal;
      MinLevel() = (l == "debug") ? kDebug : (l == "warn") ? kWarn : (l == "error") ? kError : kInfo;
    } else if (!strcmp(argv[i], "--help") || !strcmp(argv[i], "-h")) {
      Usage();
      return 0;
    } else {
      fprintf(stderr, "unknown flag: %s\n\n", argv[i]);
      Usage();
      return 2;
    }
  }

  if (opts.id == 0 || cluster.empty()) {
    Usage();
    return 2;
  }
  if (!ParseCluster(cluster, &opts.peers)) {
    fprintf(stderr, "could not parse --cluster \"%s\"\n", cluster.c_str());
    return 2;
  }
  if (opts.data_dir.empty()) opts.data_dir = "./data/n" + std::to_string(opts.id);
  if (!opts.raft_fsync) {
    MLOG_WARN("raft log fsync DISABLED (--no-raft-fsync): a power failure can lose "
              "acknowledged writes; use for benchmarking only");
  }

  Node node(opts);
  Status s = node.Start();
  if (!s.ok()) {
    fprintf(stderr, "startup failed: %s\n", s.ToString().c_str());
    return 1;
  }

  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);
  while (!g_stop) {
    struct timespec ts = {0, 100 * 1000 * 1000};
    nanosleep(&ts, nullptr);
  }
  MLOG_INFO("signal received, shutting down");
  node.Shutdown();
  return 0;
}
