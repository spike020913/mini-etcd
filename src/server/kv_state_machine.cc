#include "server/kv_state_machine.h"

#include <cinttypes>
#include <cstdlib>

#include "common/coding.h"
#include "common/dirpack.h"
#include "common/env.h"
#include "common/logging.h"
#include "server/command.h"

namespace minietcd {

namespace {
constexpr char kUserPrefix = 'u';
const char kAppliedKey[] = "s/applied";
const char kSessPrefix[] = "s/sess/";

std::string UserKey(std::string_view k) {
  std::string out;
  out.reserve(k.size() + 1);
  out.push_back(kUserPrefix);
  out.append(k);
  return out;
}
}  // namespace

KvStateMachine::KvStateMachine(std::string data_dir, DBOptions opts)
    : data_dir_(std::move(data_dir)), db_dir_(data_dir_ + "/db"), opts_(opts) {}

Status KvStateMachine::Open() {
  std::unique_lock<std::shared_mutex> l(db_mu_);
  return DB::Open(db_dir_, opts_, &db_);
}

std::string KvStateMachine::SessionKey(uint64_t client_id) {
  std::string k = kSessPrefix;
  PutFixed64(&k, client_id);
  return k;
}

Status KvStateMachine::LoadSession(uint64_t client_id, Session* s) {
  std::string raw;
  Status st = db_->Get(SessionKey(client_id), &raw);
  if (!st.ok()) return st;
  if (raw.size() < 8) return Status::Corruption("bad session record");
  s->last_seq = DecodeFixed64(raw.data());
  s->last_result.assign(raw.data() + 8, raw.size() - 8);
  return Status::OK();
}

uint64_t KvStateMachine::AppliedIndex() {
  std::shared_lock<std::shared_mutex> l(db_mu_);
  std::string raw;
  if (!db_ || !db_->Get(kAppliedKey, &raw).ok() || raw.size() != 8) return 0;
  return DecodeFixed64(raw.data());
}

std::vector<std::string> KvStateMachine::ApplyBatch(const std::vector<raft::LogEntry>& entries) {
  std::shared_lock<std::shared_mutex> l(db_mu_);
  std::vector<std::string> results;
  results.reserve(entries.size());

  WriteBatch batch;
  {
    std::lock_guard<std::mutex> sl(sess_mu_);
    for (const auto& e : entries) {
      Command cmd;
      if (!Command::Decode(e.data, &cmd)) {
        // A committed entry we cannot parse means divergent replicas ahead;
        // fail stop rather than continue with corrupt state.
        MLOG_ERROR("undecodable command at raft index %" PRIu64, e.index);
        std::abort();
      }
      if (cmd.op == Command::kNoop) {
        results.emplace_back();
        continue;
      }

      // Session dedup: a client retry of an already-applied command must not
      // re-execute — return the cached result instead (exactly-once apply).
      Session* sess = nullptr;
      if (cmd.client_id != 0) {
        auto it = sessions_.find(cmd.client_id);
        if (it == sessions_.end()) {
          Session loaded;
          LoadSession(cmd.client_id, &loaded);  // NotFound -> fresh session
          it = sessions_.emplace(cmd.client_id, std::move(loaded)).first;
        }
        sess = &it->second;
        if (cmd.seq <= sess->last_seq) {
          results.push_back(sess->last_result);
          continue;
        }
      }

      std::string result = "OK";
      if (cmd.op == Command::kPut) {
        batch.Put(UserKey(cmd.key), cmd.value);
      } else {
        batch.Delete(UserKey(cmd.key));
      }
      if (sess != nullptr) {
        sess->last_seq = cmd.seq;
        sess->last_result = result;
        std::string rec;
        PutFixed64(&rec, cmd.seq);
        rec.append(result);
        batch.Put(SessionKey(cmd.client_id), rec);  // same atomic batch
      }
      results.push_back(std::move(result));
    }
  }

  // The applied index rides in the same WriteBatch: state and progress
  // marker are atomic, which is what makes replay-from-raft-log exact.
  std::string applied;
  PutFixed64(&applied, entries.back().index);
  batch.Put(kAppliedKey, applied);

  Status s = db_->Write(&batch);
  if (!s.ok()) {
    MLOG_ERROR("state machine apply failed (fail-stop): %s", s.ToString().c_str());
    std::abort();
  }
  return results;
}

Status KvStateMachine::SaveSnapshot(uint64_t applied_index, const std::string& dest_packed_file) {
  std::shared_lock<std::shared_mutex> l(db_mu_);
  char buf[64];
  snprintf(buf, sizeof(buf), "/ckpt-%" PRIu64, applied_index);
  std::string ckpt_dir = data_dir_ + buf;
  env::RemoveDirRecursive(ckpt_dir);

  Status s = db_->Checkpoint(ckpt_dir);
  if (s.ok()) s = dirpack::Pack(ckpt_dir, dest_packed_file);
  env::RemoveDirRecursive(ckpt_dir);
  return s;
}

Status KvStateMachine::LoadSnapshot(const std::string& packed_file, uint64_t last_included_index) {
  std::unique_lock<std::shared_mutex> l(db_mu_);
  db_.reset();  // close: flush handles, stop background work
  Status s = env::RemoveDirRecursive(db_dir_);
  if (!s.ok()) return s;
  s = dirpack::Unpack(packed_file, db_dir_);
  if (!s.ok()) return s;
  s = DB::Open(db_dir_, opts_, &db_);
  if (!s.ok()) return s;
  {
    std::lock_guard<std::mutex> sl(sess_mu_);
    sessions_.clear();  // repopulated lazily from the snapshot's s/sess keys
  }
  std::string raw;
  uint64_t got = 0;
  if (db_->Get(kAppliedKey, &raw).ok() && raw.size() == 8) got = DecodeFixed64(raw.data());
  if (got != last_included_index) {
    MLOG_WARN("snapshot applied index %" PRIu64 " != last_included %" PRIu64, got,
              last_included_index);
  }
  return Status::OK();
}

Status KvStateMachine::Get(std::string_view user_key, std::string* value) {
  std::shared_lock<std::shared_mutex> l(db_mu_);
  return db_->Get(UserKey(user_key), value);
}

Status KvStateMachine::Range(std::string_view start, std::string_view end, size_t limit,
                             std::vector<std::pair<std::string, std::string>>* out, bool* more) {
  std::shared_lock<std::shared_mutex> l(db_mu_);
  std::string s = UserKey(start);
  // Empty end = to the last user key: the exclusive bound is the first key
  // past the 'u' prefix space.
  std::string e = end.empty() ? std::string(1, kUserPrefix + 1) : UserKey(end);
  Status st = db_->Range(s, e, limit, out, more);
  if (!st.ok()) return st;
  for (auto& kv : *out) kv.first.erase(0, 1);  // strip the namespace prefix
  return Status::OK();
}

std::string KvStateMachine::StatsString() {
  std::shared_lock<std::shared_mutex> l(db_mu_);
  return db_ ? db_->StatsString() : "closed";
}

}  // namespace minietcd
