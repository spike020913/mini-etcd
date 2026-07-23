// Unit tests for the LSM storage engine: bloom filters, WAL framing and
// torn-tail recovery, memtable ordering, SSTable roundtrip, and full-engine
// behavior (overwrites, tombstones, compaction, crash recovery, checkpoint).

#include <random>

#include "storage/bloom.h"
#include "storage/db.h"
#include "storage/memtable.h"
#include "storage/sstable.h"
#include "storage/wal.h"
#include "tests/test_util.h"

using namespace minietcd;

namespace {

DBOptions SmallOpts() {
  DBOptions o;
  o.memtable_bytes = 64 << 10;      // rotate every 64KB to exercise flushes
  o.l0_compaction_trigger = 2;      // compact aggressively
  o.base_level_bytes = 256 << 10;
  o.target_file_bytes = 64 << 10;
  o.wal_sync = DBOptions::WalSync::kNever;
  return o;
}

std::string Key(int i) {
  char buf[32];
  snprintf(buf, sizeof(buf), "key-%08d", i);
  return buf;
}

}  // namespace

TEST(BloomBasic) {
  BloomFilterPolicy bloom(10);
  std::vector<std::string> owned;
  for (int i = 0; i < 2000; i++) owned.push_back(Key(i));
  std::vector<std::string_view> keys(owned.begin(), owned.end());
  std::string filter;
  bloom.CreateFilter(keys, &filter);

  for (const auto& k : owned) ASSERT_TRUE(bloom.KeyMayMatch(k, filter));  // no false negatives

  int false_positives = 0;
  for (int i = 10000; i < 12000; i++)
    if (bloom.KeyMayMatch(Key(i), filter)) false_positives++;
  ASSERT_TRUE(false_positives < 100);  // ~1% expected at 10 bits/key, allow 5%
}

TEST(WalRoundtripAndTornTail) {
  std::string dir = testing_internal::TempDir("wal");
  std::string path = dir + "/wal-000001.log";
  {
    std::unique_ptr<WalWriter> w;
    ASSERT_OK(WalWriter::Open(path, &w));
    ASSERT_OK(w->AddRecord("hello"));
    ASSERT_OK(w->AddRecord(std::string(10000, 'x')));
    ASSERT_OK(w->AddRecord("world"));
    ASSERT_OK(w->Sync());
  }
  // Simulate a crash mid-write: append a garbage half-record.
  {
    FILE* f = fopen(path.c_str(), "ab");
    const char garbage[] = "\x12\x34\x56\x78\xff\xff\xff\xff partial";
    fwrite(garbage, 1, sizeof(garbage), f);
    fclose(f);
  }
  std::vector<std::string> recs;
  ASSERT_OK(WalReader::ReadAll(path, &recs));
  ASSERT_EQ(recs.size(), 3u);
  ASSERT_EQ(recs[0], "hello");
  ASSERT_EQ(recs[1].size(), 10000u);
  ASSERT_EQ(recs[2], "world");
}

TEST(WriteBatchEncoding) {
  WriteBatch b;
  b.Put("a", "1");
  b.Delete("b");
  b.Put("c", "3");
  b.SetSequence(41);
  ASSERT_EQ(b.Count(), 3u);
  ASSERT_EQ(b.MaxSequence(), 43u);

  std::vector<std::string> seen;
  ASSERT_OK(b.ForEach([&](SequenceNumber seq, ValueType t, std::string_view k,
                          std::string_view v) {
    seen.push_back(std::to_string(seq) + ":" + std::string(k) + ":" +
                   (t == kTypeValue ? std::string(v) : "<del>"));
  }));
  ASSERT_EQ(seen.size(), 3u);
  ASSERT_EQ(seen[0], "41:a:1");
  ASSERT_EQ(seen[1], "42:b:<del>");
  ASSERT_EQ(seen[2], "43:c:3");
}

TEST(MemTableNewestVersionWins) {
  MemTable m;
  m.Add(1, kTypeValue, "k", "v1");
  m.Add(2, kTypeValue, "k", "v2");
  std::string v;
  bool deleted = false;
  ASSERT_TRUE(m.Get("k", &v, &deleted));
  ASSERT_FALSE(deleted);
  ASSERT_EQ(v, "v2");

  m.Add(3, kTypeDeletion, "k", "");
  ASSERT_TRUE(m.Get("k", &v, &deleted));
  ASSERT_TRUE(deleted);

  ASSERT_FALSE(m.Get("missing", &v, &deleted));
}

TEST(SSTableRoundtrip) {
  std::string dir = testing_internal::TempDir("sst");
  std::string path = dir + "/000001.sst";
  {
    TableBuilder b(path, TableOptions{});
    for (int i = 0; i < 5000; i++) b.Add(Key(i), i + 1, kTypeValue, "val-" + std::to_string(i));
    ASSERT_OK(b.Finish());
    ASSERT_EQ(b.NumEntries(), 5000u);
    ASSERT_EQ(b.min_user_key(), Key(0));
    ASSERT_EQ(b.max_user_key(), Key(4999));
  }
  std::shared_ptr<Table> t;
  ASSERT_OK(Table::Open(path, TableOptions{}, &t));
  ASSERT_EQ(t->num_entries(), 5000u);

  std::string v;
  bool deleted;
  for (int i : {0, 1, 42, 2500, 4999}) {
    ASSERT_TRUE(t->Get(Key(i), &v, &deleted));
    ASSERT_FALSE(deleted);
    ASSERT_EQ(v, "val-" + std::to_string(i));
  }
  ASSERT_FALSE(t->Get("nope", &v, &deleted));
  ASSERT_FALSE(t->Get(Key(5001), &v, &deleted));

  // Full scan sees every entry in order.
  auto it = t->NewIterator();
  int n = 0;
  std::string last;
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    std::string cur(it->entry().user_key);
    ASSERT_TRUE(last.empty() || last < cur);
    last = cur;
    n++;
  }
  ASSERT_EQ(n, 5000);
}

TEST(DBPutGetDeleteOverwrite) {
  std::string dir = testing_internal::TempDir("db-basic");
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(dir, SmallOpts(), &db));

  ASSERT_OK(db->Put("a", "1"));
  ASSERT_OK(db->Put("b", "2"));
  std::string v;
  ASSERT_OK(db->Get("a", &v));
  ASSERT_EQ(v, "1");

  ASSERT_OK(db->Put("a", "1.1"));  // overwrite
  ASSERT_OK(db->Get("a", &v));
  ASSERT_EQ(v, "1.1");

  ASSERT_OK(db->Delete("a"));
  ASSERT_TRUE(db->Get("a", &v).IsNotFound());
  ASSERT_OK(db->Get("b", &v));  // neighbor unaffected
}

TEST(DBFlushCompactionAndReadBack) {
  std::string dir = testing_internal::TempDir("db-compact");
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(dir, SmallOpts(), &db));

  const int kN = 20000;
  std::mt19937 rng(7);
  for (int i = 0; i < kN; i++) ASSERT_OK(db->Put(Key(i), "v" + std::to_string(i)));
  // Overwrite a random subset and delete another to exercise shadowing.
  for (int i = 0; i < 2000; i++) {
    int k = rng() % kN;
    ASSERT_OK(db->Put(Key(k), "V" + std::to_string(k)));
  }
  for (int i = 0; i < kN; i += 100) ASSERT_OK(db->Delete(Key(i)));

  ASSERT_OK(db->CompactAll());

  std::string v;
  for (int i = 0; i < kN; i++) {
    Status s = db->Get(Key(i), &v);
    if (i % 100 == 0) {
      ASSERT_TRUE(s.IsNotFound());
    } else {
      ASSERT_OK(s);
      ASSERT_TRUE(v == "v" + std::to_string(i) || v == "V" + std::to_string(i));
    }
  }
}

TEST(DBRangeScan) {
  std::string dir = testing_internal::TempDir("db-range");
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(dir, SmallOpts(), &db));

  for (int i = 0; i < 1000; i++) ASSERT_OK(db->Put(Key(i), std::to_string(i)));
  ASSERT_OK(db->Delete(Key(500)));
  ASSERT_OK(db->Flush());
  for (int i = 1000; i < 1200; i++) ASSERT_OK(db->Put(Key(i), std::to_string(i)));  // in memtable

  std::vector<std::pair<std::string, std::string>> out;
  bool more;
  ASSERT_OK(db->Range(Key(498), Key(503), 0, &out, &more));
  ASSERT_EQ(out.size(), 4u);  // 498,499,501,502 (500 deleted)
  ASSERT_EQ(out[0].first, Key(498));
  ASSERT_EQ(out[2].first, Key(501));

  // Limit + spanning flushed and unflushed data.
  ASSERT_OK(db->Range(Key(995), "", 10, &out, &more));
  ASSERT_EQ(out.size(), 10u);
  ASSERT_TRUE(more);
  ASSERT_EQ(out[5].first, Key(1000));
}

TEST(DBCrashRecovery) {
  std::string dir = testing_internal::TempDir("db-recover");
  DBOptions opts = SmallOpts();
  {
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(dir, opts, &db));
    for (int i = 0; i < 5000; i++) ASSERT_OK(db->Put(Key(i), "v" + std::to_string(i)));
    ASSERT_OK(db->Delete(Key(7)));
    // No Flush(): destructor leaves the tail only in the WAL, like a crash
    // right after the last write (kNever sync => OS may lose it on power
    // failure, but not on process death; under raft the raft log covers it).
  }
  {
    std::unique_ptr<DB> db;
    ASSERT_OK(DB::Open(dir, opts, &db));
    std::string v;
    for (int i : {0, 1, 4999, 2500}) {
      ASSERT_OK(db->Get(Key(i), &v));
      ASSERT_EQ(v, "v" + std::to_string(i));
    }
    ASSERT_TRUE(db->Get(Key(7), &v).IsNotFound());
    // Writes continue with monotonically increasing sequences.
    ASSERT_OK(db->Put("post-recovery", "yes"));
    ASSERT_OK(db->Get("post-recovery", &v));
  }
}

TEST(DBCheckpoint) {
  std::string dir = testing_internal::TempDir("db-ckpt");
  std::string ckpt = dir + "-copy";
  env::RemoveDirRecursive(ckpt);
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(dir, SmallOpts(), &db));
  for (int i = 0; i < 3000; i++) ASSERT_OK(db->Put(Key(i), "v" + std::to_string(i)));
  ASSERT_OK(db->Checkpoint(ckpt));

  // Keep writing to the source after the checkpoint.
  for (int i = 0; i < 100; i++) ASSERT_OK(db->Put(Key(i), "AFTER"));

  std::unique_ptr<DB> copy;
  ASSERT_OK(DB::Open(ckpt, SmallOpts(), &copy));
  std::string v;
  for (int i : {0, 99, 1500, 2999}) {
    ASSERT_OK(copy->Get(Key(i), &v));
    ASSERT_EQ(v, "v" + std::to_string(i));  // point-in-time: no "AFTER"
  }
  ASSERT_EQ(copy->ApproxEntries(), 3000u);
}

RUN_ALL_TESTS_MAIN()
