// mini-etcd-cli: command-line client.
//
//   mini-etcd-cli --endpoints 127.0.0.1:6001,127.0.0.1:6002 put k v
//   mini-etcd-cli --endpoints ... get k [--serializable]
//   mini-etcd-cli --endpoints ... del k
//   mini-etcd-cli --endpoints ... range START [END] [--limit N]
//   mini-etcd-cli --endpoints ... status

#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "client/client.h"

using namespace minietcd;

namespace {

std::vector<std::string> SplitCsv(const std::string& s) {
  std::vector<std::string> out;
  size_t pos = 0;
  while (pos < s.size()) {
    size_t end = s.find(',', pos);
    if (end == std::string::npos) end = s.size();
    if (end > pos) out.push_back(s.substr(pos, end - pos));
    pos = end + 1;
  }
  return out;
}

int Usage() {
  fprintf(stderr,
          "usage: mini-etcd-cli --endpoints host:port[,host:port...] <command>\n"
          "commands:\n"
          "  put KEY VALUE            replicated write (waits for commit+apply)\n"
          "  get KEY [--serializable] linearizable read (default) or local stale read\n"
          "  del KEY\n"
          "  range START [END] [--limit N]\n"
          "  status                   per-node role/term/indexes/storage\n");
  return 2;
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> endpoints;
  std::vector<std::string> args;
  bool serializable = false;
  uint32_t limit = 0;

  for (int i = 1; i < argc; i++) {
    if (!strcmp(argv[i], "--endpoints") && i + 1 < argc) {
      endpoints = SplitCsv(argv[++i]);
    } else if (!strcmp(argv[i], "--serializable")) {
      serializable = true;
    } else if (!strcmp(argv[i], "--limit") && i + 1 < argc) {
      limit = atoi(argv[++i]);
    } else {
      args.push_back(argv[i]);
    }
  }
  if (endpoints.empty()) endpoints = {"127.0.0.1:6001"};
  if (args.empty()) return Usage();

  client::ClientOptions copts;
  copts.linearizable_reads = !serializable;
  client::Client cli(endpoints, copts);
  const std::string& cmd = args[0];

  if (cmd == "put" && args.size() == 3) {
    std::string err = cli.Put(args[1], args[2]);
    if (!err.empty()) {
      fprintf(stderr, "error: %s\n", err.c_str());
      return 1;
    }
    printf("OK\n");
  } else if (cmd == "get" && args.size() == 2) {
    std::string value;
    bool found = false;
    std::string err = cli.Get(args[1], &value, &found);
    if (!err.empty()) {
      fprintf(stderr, "error: %s\n", err.c_str());
      return 1;
    }
    if (!found) {
      fprintf(stderr, "(not found)\n");
      return 1;
    }
    printf("%s\n", value.c_str());
  } else if (cmd == "del" && args.size() == 2) {
    std::string err = cli.Delete(args[1]);
    if (!err.empty()) {
      fprintf(stderr, "error: %s\n", err.c_str());
      return 1;
    }
    printf("OK\n");
  } else if (cmd == "range" && (args.size() == 2 || args.size() == 3)) {
    std::vector<std::pair<std::string, std::string>> kvs;
    bool more = false;
    std::string end = args.size() == 3 ? args[2] : "";
    std::string err = cli.Range(args[1], end, limit, &kvs, &more);
    if (!err.empty()) {
      fprintf(stderr, "error: %s\n", err.c_str());
      return 1;
    }
    for (auto& kv : kvs) printf("%s: %s\n", kv.first.c_str(), kv.second.c_str());
    if (more) printf("... (truncated at limit=%u)\n", limit);
  } else if (cmd == "status") {
    for (const auto& ep : endpoints) {
      StatusResponse s;
      if (!cli.StatusOf(ep, &s)) {
        printf("%-22s UNREACHABLE\n", ep.c_str());
        continue;
      }
      printf("%-22s id=%u %-9s term=%" PRIu64 " leader=%u commit=%" PRIu64 " applied=%" PRIu64
             " last=%" PRIu64 " snap=%" PRIu64 "\n",
             ep.c_str(), s.id(), s.role().c_str(), s.term(), s.leader_id(), s.commit_index(),
             s.applied_index(), s.last_log_index(), s.snapshot_index());
      printf("%-22s   storage: %s\n", "", s.storage_stats().c_str());
    }
  } else {
    return Usage();
  }
  return 0;
}
