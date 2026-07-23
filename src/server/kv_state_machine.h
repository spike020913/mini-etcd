#pragma once

// The replicated state machine: applies committed raft entries to the LSM
// engine and answers reads.
//
// Key namespace inside the engine (1-byte prefixes keep user keys, system
// state and sessions from colliding):
//   'u' + user_key            user data
//   "s/applied"               fixed64 applied raft index — written in the
//                             SAME WriteBatch as the entries it covers, so
//                             engine state and applied index are atomic
//   "s/sess/" + client_id     fixed64 last_seq | lenpref cached result —
//                             session table for exactly-once client retries
//
// Because the applied index and session table ride in the data WriteBatch,
// a crash can never observe "applied but not recorded" or vice versa; on
// restart raft replays the log strictly above AppliedIndex(). This is why
// the engine's own WAL may run without fsync under raft (the raft log is
// fsynced and is the recovery source of truth).

#include <cstdint>
#include <map>
#include <memory>
#include <shared_mutex>
#include <string>
#include <vector>

#include "common/status.h"
#include "raft/messages.h"
#include "storage/db.h"

namespace minietcd {

class KvStateMachine {
 public:
  KvStateMachine(std::string data_dir, DBOptions opts);

  Status Open();

  // --- raft hooks ---
  std::vector<std::string> ApplyBatch(const std::vector<raft::LogEntry>& entries);
  uint64_t AppliedIndex();
  Status SaveSnapshot(uint64_t applied_index, const std::string& dest_packed_file);
  Status LoadSnapshot(const std::string& packed_file, uint64_t last_included_index);

  // --- reads (validity gated by raft ReadBarrier for linearizable mode) ---
  Status Get(std::string_view user_key, std::string* value);
  Status Range(std::string_view start, std::string_view end, size_t limit,
               std::vector<std::pair<std::string, std::string>>* out, bool* more);

  std::string StatsString();

 private:
  struct Session {
    uint64_t last_seq = 0;
    std::string last_result;
  };
  static std::string SessionKey(uint64_t client_id);
  Status LoadSession(uint64_t client_id, Session* s);

  const std::string data_dir_, db_dir_;
  const DBOptions opts_;

  // Reads/applies take shared; snapshot install swaps the DB under unique.
  std::shared_mutex db_mu_;
  std::unique_ptr<DB> db_;

  // Hot cache of the session table (backed by s/sess/* keys).
  std::mutex sess_mu_;
  std::map<uint64_t, Session> sessions_;
};

}  // namespace minietcd
