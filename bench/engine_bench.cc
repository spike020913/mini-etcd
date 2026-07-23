// Storage-engine microbenchmark (no network, no raft): isolates the LSM
// write and read paths. This is the number to compare against LevelDB-style
// engines; the end-to-end cluster number (ycsb_bench) additionally pays for
// raft replication + gRPC.
//
//   engine-bench [--n 1000000] [--value-bytes 100] [--batch 100]
//                [--dir ./bench-engine] [--wal-sync never|always]

#include <chrono>
#include <cinttypes>
#include <cstring>
#include <random>

#include "storage/db.h"
#include "common/env.h"

using namespace minietcd;
using Clock = std::chrono::steady_clock;

namespace {
std::string Key(uint64_t i) {
  char buf[32];
  snprintf(buf, sizeof(buf), "user%012" PRIu64, i);
  return buf;
}
double Secs(Clock::time_point a, Clock::time_point b) {
  return std::chrono::duration<double>(b - a).count();
}
}  // namespace

int main(int argc, char** argv) {
  uint64_t n = 1000000;
  size_t value_bytes = 100, batch = 100;
  std::string dir = "./bench-engine";
  DBOptions opts;
  for (int i = 1; i < argc; i++) {
    auto next = [&] { return argv[++i]; };
    if (!strcmp(argv[i], "--n")) n = strtoull(next(), nullptr, 10);
    else if (!strcmp(argv[i], "--value-bytes")) value_bytes = strtoull(next(), nullptr, 10);
    else if (!strcmp(argv[i], "--batch")) batch = strtoull(next(), nullptr, 10);
    else if (!strcmp(argv[i], "--dir")) dir = next();
    else if (!strcmp(argv[i], "--wal-sync"))
      opts.wal_sync = strcmp(next(), "always") ? DBOptions::WalSync::kNever
                                               : DBOptions::WalSync::kEveryWrite;
  }
  env::RemoveDirRecursive(dir);

  std::unique_ptr<DB> db;
  Status s = DB::Open(dir, opts, &db);
  if (!s.ok()) {
    fprintf(stderr, "open: %s\n", s.ToString().c_str());
    return 1;
  }
  std::mt19937_64 rng(42);
  std::string value(value_bytes, 'x');

  // ---- sequential fill, batched (the shape of raft applier writes) ----
  auto t0 = Clock::now();
  for (uint64_t i = 0; i < n;) {
    WriteBatch b;
    for (size_t j = 0; j < batch && i < n; j++, i++) b.Put(Key(i), value);
    s = db->Write(&b);
    if (!s.ok()) {
      fprintf(stderr, "write: %s\n", s.ToString().c_str());
      return 1;
    }
  }
  auto t1 = Clock::now();
  printf("fillseq-batch%-4zu %10.0f writes/s  (%" PRIu64 " x %zuB values)\n", batch,
         n / Secs(t0, t1), n, value_bytes);

  // ---- single-key writes (worst case: one WAL record per key) ----
  const uint64_t n_single = n / 10;
  t0 = Clock::now();
  for (uint64_t i = 0; i < n_single; i++) db->Put(Key(rng() % n), value);
  t1 = Clock::now();
  printf("overwrite-single  %10.0f writes/s  (%" PRIu64 " ops)\n", n_single / Secs(t0, t1),
         n_single);

  // ---- random point reads (bloom filters doing their job) ----
  const uint64_t n_reads = n / 10;
  std::string v;
  uint64_t found = 0;
  t0 = Clock::now();
  for (uint64_t i = 0; i < n_reads; i++)
    if (db->Get(Key(rng() % n), &v).ok()) found++;
  t1 = Clock::now();
  printf("readrandom        %10.0f reads/s   (%" PRIu64 " ops, %" PRIu64 " found)\n",
         n_reads / Secs(t0, t1), n_reads, found);

  // ---- reads of absent keys (pure bloom negative path) ----
  t0 = Clock::now();
  uint64_t misses = 0;
  for (uint64_t i = 0; i < n_reads; i++)
    if (db->Get(Key(n + rng() % n), &v).IsNotFound()) misses++;
  t1 = Clock::now();
  printf("readmissing       %10.0f reads/s   (%" PRIu64 " ops)\n", n_reads / Secs(t0, t1),
         misses);

  printf("stats: %s\n", db->StatsString().c_str());
  return 0;
}
