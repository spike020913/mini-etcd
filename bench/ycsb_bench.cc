// YCSB-style benchmark driver for mini-etcd.
//
// Implements the six YCSB core workloads with the standard parameters
// (zipfian theta=0.99, "latest" distribution for D, scan lengths 1..100 for
// E), so results are comparable to running go-ycsb against etcd or Redis —
// see docs/BENCHMARKS.md for the exact comparison methodology.
//
//   mini-etcd-bench --endpoints 127.0.0.1:6001,... --workload load
//       --recordcount 100000 --threads 32
//   mini-etcd-bench --endpoints ... --workload a --operationcount 100000
//
// Workloads: load = bulk insert of recordcount keys
//   A 50/50 read/update   B 95/5 read/update    C 100 read
//   D 95/5 read-latest/insert                   E 95/5 scan/insert
//   F 50/50 read/read-modify-write
//
// Reads are linearizable by default (like etcd); --serializable switches to
// local stale reads on whichever node the client is connected to.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cmath>
#include <cstring>
#include <map>
#include <mutex>
#include <random>
#include <thread>
#include <vector>

#include "client/client.h"

using namespace minietcd;
using Clock = std::chrono::steady_clock;

namespace {

// ---------------------------------------------------------------------------
// YCSB zipfian generator (Gray et al., "Quickly Generating Billion-Record
// Synthetic Databases") — same algorithm YCSB core uses, theta = 0.99.
// ---------------------------------------------------------------------------
class Zipfian {
 public:
  Zipfian(uint64_t n, double theta = 0.99) : n_(n), theta_(theta) {
    for (uint64_t i = 1; i <= n_; i++) zetan_ += 1.0 / std::pow(static_cast<double>(i), theta_);
    zeta2_ = 1.0 + std::pow(0.5, theta_);
    alpha_ = 1.0 / (1.0 - theta_);
    eta_ = (1.0 - std::pow(2.0 / static_cast<double>(n_), 1.0 - theta_)) /
           (1.0 - zeta2_ / zetan_);
  }

  template <typename Rng>
  uint64_t Next(Rng& rng) {
    double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng);
    double uz = u * zetan_;
    if (uz < 1.0) return 0;
    if (uz < zeta2_) return 1;
    auto v = static_cast<uint64_t>(static_cast<double>(n_) *
                                   std::pow(eta_ * u - eta_ + 1.0, alpha_));
    return std::min(v, n_ - 1);
  }

 private:
  uint64_t n_;
  double theta_, zetan_ = 0, zeta2_, alpha_, eta_;
};

std::string KeyName(uint64_t i) {
  char buf[32];
  snprintf(buf, sizeof(buf), "user%012" PRIu64, i);
  return buf;
}

std::string RandomValue(std::mt19937_64& rng, size_t n) {
  static const char cs[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
  std::string v(n, 'x');
  for (auto& c : v) c = cs[rng() % (sizeof(cs) - 1)];
  return v;
}

struct OpStats {
  std::vector<uint32_t> lat_us;  // per-op latency
  uint64_t errors = 0;
};

struct Config {
  std::vector<std::string> endpoints;
  std::string workload = "a";
  uint64_t recordcount = 100000;
  uint64_t operationcount = 100000;
  int threads = 16;
  size_t value_bytes = 100;
  double zipf_theta = 0.99;
  bool serializable = false;
};

void Percentiles(const char* name, std::vector<uint32_t>& v, uint64_t errors) {
  if (v.empty()) return;
  std::sort(v.begin(), v.end());
  auto pct = [&](double p) { return v[std::min(v.size() - 1, static_cast<size_t>(p * v.size()))]; };
  printf("  %-7s n=%-9zu p50=%uus p90=%uus p95=%uus p99=%uus p99.9=%uus max=%uus%s%" PRIu64 "\n",
         name, v.size(), pct(0.50), pct(0.90), pct(0.95), pct(0.99), pct(0.999), v.back(),
         errors ? " errors=" : "", errors);
}

enum class Op { kRead, kUpdate, kInsert, kScan, kRmw };

// Per-workload operation mix (YCSB core defaults).
Op PickOp(const std::string& w, std::mt19937_64& rng) {
  double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng);
  if (w == "a") return u < 0.5 ? Op::kRead : Op::kUpdate;
  if (w == "b") return u < 0.95 ? Op::kRead : Op::kUpdate;
  if (w == "c") return Op::kRead;
  if (w == "d") return u < 0.95 ? Op::kRead : Op::kInsert;
  if (w == "e") return u < 0.95 ? Op::kScan : Op::kInsert;
  if (w == "f") return u < 0.5 ? Op::kRead : Op::kRmw;
  return Op::kRead;
}

}  // namespace

int main(int argc, char** argv) {
  Config cfg;
  for (int i = 1; i < argc; i++) {
    auto next = [&]() -> const char* {
      if (i + 1 >= argc) {
        fprintf(stderr, "missing value for %s\n", argv[i]);
        exit(2);
      }
      return argv[++i];
    };
    if (!strcmp(argv[i], "--endpoints")) {
      std::string s = next();
      size_t pos = 0;
      while (pos < s.size()) {
        size_t end = s.find(',', pos);
        if (end == std::string::npos) end = s.size();
        cfg.endpoints.push_back(s.substr(pos, end - pos));
        pos = end + 1;
      }
    } else if (!strcmp(argv[i], "--workload")) {
      cfg.workload = next();
    } else if (!strcmp(argv[i], "--recordcount")) {
      cfg.recordcount = strtoull(next(), nullptr, 10);
    } else if (!strcmp(argv[i], "--operationcount")) {
      cfg.operationcount = strtoull(next(), nullptr, 10);
    } else if (!strcmp(argv[i], "--threads")) {
      cfg.threads = atoi(next());
    } else if (!strcmp(argv[i], "--value-bytes")) {
      cfg.value_bytes = strtoull(next(), nullptr, 10);
    } else if (!strcmp(argv[i], "--zipf-theta")) {
      cfg.zipf_theta = atof(next());
    } else if (!strcmp(argv[i], "--serializable")) {
      cfg.serializable = true;
    } else {
      fprintf(stderr,
              "usage: mini-etcd-bench --endpoints h:p,... --workload load|a|b|c|d|e|f\n"
              "  [--recordcount N] [--operationcount N] [--threads N]\n"
              "  [--value-bytes N] [--zipf-theta F] [--serializable]\n");
      return 2;
    }
  }
  if (cfg.endpoints.empty()) cfg.endpoints = {"127.0.0.1:6001"};

  const bool is_load = (cfg.workload == "load");
  const uint64_t total_ops = is_load ? cfg.recordcount : cfg.operationcount;
  printf("mini-etcd-bench: workload=%s records=%" PRIu64 " ops=%" PRIu64
         " threads=%d value=%zuB reads=%s\n",
         cfg.workload.c_str(), cfg.recordcount, total_ops, cfg.threads, cfg.value_bytes,
         cfg.serializable ? "serializable" : "linearizable");

  std::atomic<uint64_t> next_op{0};
  std::atomic<uint64_t> insert_cursor{cfg.recordcount};  // D/E inserts append
  std::map<std::string, OpStats> merged;
  std::mutex merged_mu;

  auto worker = [&](int tid) {
    client::ClientOptions copts;
    copts.linearizable_reads = !cfg.serializable;
    client::Client cli(cfg.endpoints, copts);
    std::mt19937_64 rng(0x5eed ^ (tid * 7919));
    Zipfian zipf(cfg.recordcount, cfg.zipf_theta);
    std::map<std::string, OpStats> local;

    while (true) {
      uint64_t op_idx = next_op.fetch_add(1);
      if (op_idx >= total_ops) break;

      const char* op_name;
      std::string err;
      auto start = Clock::now();

      if (is_load) {
        op_name = "insert";
        err = cli.Put(KeyName(op_idx), RandomValue(rng, cfg.value_bytes));
      } else {
        Op op = PickOp(cfg.workload, rng);
        switch (op) {
          case Op::kRead: {
            op_name = "read";
            uint64_t k;
            if (cfg.workload == "d") {  // read-latest
              uint64_t newest = insert_cursor.load() - 1;
              uint64_t off = zipf.Next(rng);
              k = newest > off ? newest - off : 0;
            } else {
              k = zipf.Next(rng);
            }
            std::string v;
            bool found;
            err = cli.Get(KeyName(k), &v, &found);
            break;
          }
          case Op::kUpdate:
            op_name = "update";
            err = cli.Put(KeyName(zipf.Next(rng)), RandomValue(rng, cfg.value_bytes));
            break;
          case Op::kInsert:
            op_name = "insert";
            err = cli.Put(KeyName(insert_cursor.fetch_add(1)), RandomValue(rng, cfg.value_bytes));
            break;
          case Op::kScan: {
            op_name = "scan";
            uint32_t len = 1 + rng() % 100;
            std::vector<std::pair<std::string, std::string>> kvs;
            bool more;
            err = cli.Range(KeyName(zipf.Next(rng)), "", len, &kvs, &more);
            break;
          }
          case Op::kRmw: {
            op_name = "rmw";
            std::string k = KeyName(zipf.Next(rng)), v;
            bool found;
            err = cli.Get(k, &v, &found);
            if (err.empty()) err = cli.Put(k, RandomValue(rng, cfg.value_bytes));
            break;
          }
        }
      }

      auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start);
      auto& st = local[op_name];
      st.lat_us.push_back(static_cast<uint32_t>(us.count()));
      if (!err.empty()) {
        st.errors++;
        if (st.errors <= 3) fprintf(stderr, "[t%d] %s error: %s\n", tid, op_name, err.c_str());
      }
    }

    std::lock_guard<std::mutex> l(merged_mu);
    for (auto& [name, st] : local) {
      auto& m = merged[name];
      m.lat_us.insert(m.lat_us.end(), st.lat_us.begin(), st.lat_us.end());
      m.errors += st.errors;
    }
  };

  auto wall_start = Clock::now();
  std::vector<std::thread> threads;
  for (int t = 0; t < cfg.threads; t++) threads.emplace_back(worker, t);
  for (auto& t : threads) t.join();
  double secs = std::chrono::duration<double>(Clock::now() - wall_start).count();

  uint64_t done = 0, errors = 0;
  for (auto& [name, st] : merged) {
    done += st.lat_us.size();
    errors += st.errors;
  }
  printf("finished %" PRIu64 " ops in %.2fs -> %.0f ops/s (%" PRIu64 " errors)\n", done, secs,
         done / secs, errors);
  for (auto& [name, st] : merged) Percentiles(name.c_str(), st.lat_us, st.errors);
  return errors * 20 > done ? 1 : 0;  // fail if >5% errors
}
