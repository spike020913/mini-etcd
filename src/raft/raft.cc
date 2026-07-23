#include "raft/raft.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cinttypes>

#include "common/env.h"
#include "common/logging.h"

namespace minietcd {
namespace raft {

Raft::Raft(RaftOptions opts, Transport* transport, StateMachineHooks hooks)
    : opts_(std::move(opts)), transport_(transport), hooks_(std::move(hooks)),
      rng_(std::random_device{}() ^ (opts_.id * 0x9e3779b9u)) {
  for (const auto& p : opts_.peers) {
    if (p.id != opts_.id) peers_[p.id].info = p;
  }
}

Raft::~Raft() { Shutdown(); }

Status Raft::Start() {
  std::unique_lock<std::mutex> lk(mu_);
  HardState hs;
  Status s = LoadHardState(opts_.data_dir, &hs);
  if (s.ok()) {
    term_ = hs.term;
    voted_for_ = hs.voted_for;
  } else if (!s.IsNotFound()) {
    return s;
  }

  s = log_.Open(opts_.data_dir, opts_.fsync);
  if (!s.ok()) return s;

  // The state machine's durable applied index is the recovery floor: entries
  // at or below it are already reflected in the engine and are skipped.
  applied_ = hooks_.applied_index ? hooks_.applied_index() : 0;
  if (applied_ < log_.base_index()) {
    // Cannot happen if snapshots are taken after checkpointing the engine;
    // fail loudly rather than serve a hole.
    return Status::Corruption("state machine behind raft snapshot");
  }
  commit_ = applied_;

  // Recover the newest local snapshot pack (served to lagging peers).
  std::string snapdir = opts_.data_dir + "/snap";
  env::CreateDirs(snapdir);
  std::vector<std::string> names;
  env::ListDir(snapdir, &names);
  for (const auto& n : names) {
    uint64_t idx, tm;
    if (sscanf(n.c_str(), "snap-%" PRIu64 "-%" PRIu64 ".bin", &idx, &tm) == 2) {
      if (idx >= snap_index_ && idx >= log_.base_index()) {
        snap_index_ = idx;
        snap_term_ = tm;
        snap_path_ = snapdir + "/" + n;
      }
    }
  }

  ResetElectionDeadlineLocked();
  started_ = true;
  ticker_ = std::thread([this] { TickerLoop(); });
  persister_ = std::thread([this] { PersisterLoop(); });
  applier_ = std::thread([this] { ApplierLoop(); });
  for (auto& [id, p] : peers_) {
    p.replicator = std::thread([this, pid = id] { ReplicatorLoop(pid); });
  }
  MLOG_INFO("raft %u started: term=%" PRIu64 " log=[%" PRIu64 ",%" PRIu64 "] applied=%" PRIu64,
            opts_.id, term_, log_.base_index(), log_.last_index(), applied_);
  return Status::OK();
}

void Raft::Shutdown() {
  std::unique_lock<std::mutex> lk(mu_);
  if (!started_ || shutting_down_) return;
  shutting_down_ = true;
  FailWaitersLocked(ProposeErr::kShutdown);
  repl_cv_.notify_all();
  apply_cv_.notify_all();
  persist_cv_.notify_all();
  idle_cv_.notify_all();
  while (inflight_rpcs_ > 0) idle_cv_.wait(lk);
  lk.unlock();

  if (ticker_.joinable()) ticker_.join();
  if (persister_.joinable()) persister_.join();
  if (applier_.joinable()) applier_.join();
  for (auto& [id, p] : peers_)
    if (p.replicator.joinable()) p.replicator.join();
}

// ---------------------------------------------------------------------------
// Helpers (mu_ held)
// ---------------------------------------------------------------------------

void Raft::PersistHardStateLocked() {
  Status s = SaveHardState(opts_.data_dir, {term_, voted_for_});
  if (!s.ok()) MLOG_ERROR("raft %u: persist hardstate failed: %s", opts_.id, s.ToString().c_str());
}

void Raft::ResetElectionDeadlineLocked() {
  std::uniform_int_distribution<int> dist(opts_.election_timeout_min_ms,
                                          opts_.election_timeout_max_ms);
  election_deadline_ = Clock::now() + std::chrono::milliseconds(dist(rng_));
}

bool Raft::LogUpToDateLocked(uint64_t last_term, uint64_t last_index) const {
  // §5.4.1: candidate's log must be at least as up-to-date as ours.
  if (last_term != log_.last_term()) return last_term > log_.last_term();
  return last_index >= log_.last_index();
}

void Raft::FailWaitersLocked(ProposeErr err) {
  for (auto& [idx, p] : pending_) {
    p.promise.set_value({err, "", leader_id_});
  }
  pending_.clear();
  for (auto& b : barriers_) b.promise.set_value({err, "", leader_id_});
  barriers_.clear();
}

void Raft::StepDownLocked(uint64_t term, uint32_t leader_id, const char* why) {
  bool was_leader = (role_ == Role::kLeader);
  if (term > term_) {
    term_ = term;
    voted_for_ = 0;
    PersistHardStateLocked();  // durable before any response reflects it
  }
  role_ = Role::kFollower;
  leader_id_ = leader_id;
  if (was_leader || !pending_.empty() || !barriers_.empty()) {
    // Proposals may still commit under the next leader, but we can no longer
    // learn their outcome here; clients retry and dedup makes that safe.
    FailWaitersLocked(ProposeErr::kNotLeader);
  }
  ResetElectionDeadlineLocked();
  repl_cv_.notify_all();
  if (was_leader) MLOG_INFO("raft %u: stepping down at term %" PRIu64 " (%s)", opts_.id, term_, why);
}

void Raft::BecomeLeaderLocked() {
  role_ = Role::kLeader;
  leader_id_ = opts_.id;
  for (auto& [id, p] : peers_) {
    p.next = log_.last_index() + 1;
    p.match = 0;
    p.ack_seq = 0;
    p.last_resp = Clock::now();
  }
  // Term-opening no-op (§5.4.2 / figure 8): the leader may only count
  // replicas for entries of its own term, so committing this no-op is what
  // commits the whole prior tail — and is the precondition for ReadIndex.
  LogEntry noop;
  noop.term = term_;
  noop.index = log_.last_index() + 1;
  noop_index_ = noop.index;
  log_.AppendVolatile({std::move(noop)});
  persist_cv_.notify_all();
  repl_cv_.notify_all();
  MLOG_INFO("raft %u: elected leader at term %" PRIu64 " (noop@%" PRIu64 ")", opts_.id, term_,
            noop_index_);
}

void Raft::AdvanceCommitLocked() {
  if (role_ != Role::kLeader) return;
  // The leader counts itself only up to what it has fsynced.
  std::vector<uint64_t> matches;
  matches.push_back(log_.durable_index());
  for (auto& [id, p] : peers_) matches.push_back(p.match);
  std::sort(matches.begin(), matches.end(), std::greater<uint64_t>());
  uint64_t n = matches[QuorumSize() - 1];  // highest index on a quorum
  if (n <= commit_) return;
  // §5.4.2: only entries of the current term commit by counting replicas;
  // older entries commit transitively.
  if (log_.TermAt(n) != term_) return;
  commit_ = n;
  apply_cv_.notify_all();
  repl_cv_.notify_all();  // propagate the new commit index promptly
}

void Raft::CheckBarriersLocked() {
  for (auto& b : barriers_) {
    if (b.confirmed) continue;
    uint64_t acks = 1;  // self
    for (auto& [id, p] : peers_)
      if (p.ack_seq >= b.seq) acks++;
    if (acks >= QuorumSize()) b.confirmed = true;
  }
  apply_cv_.notify_all();
}

// ---------------------------------------------------------------------------
// Client API
// ---------------------------------------------------------------------------

std::future<ApplyResult> Raft::Propose(std::string command) {
  std::unique_lock<std::mutex> lk(mu_);
  std::promise<ApplyResult> promise;
  auto fut = promise.get_future();
  if (shutting_down_) {
    promise.set_value({ProposeErr::kShutdown, "", 0});
    return fut;
  }
  if (role_ != Role::kLeader) {
    promise.set_value({ProposeErr::kNotLeader, "", leader_id_});
    return fut;
  }
  LogEntry e;
  e.term = term_;
  e.index = log_.last_index() + 1;
  e.data = std::move(command);
  log_.AppendVolatile({std::move(e)});
  pending_[log_.last_index()] = PendingProposal{term_, std::move(promise)};
  persist_cv_.notify_all();  // group-committed by the persister
  repl_cv_.notify_all();     // pipelined out by the replicators
  return fut;
}

std::future<ApplyResult> Raft::ReadBarrier() {
  std::unique_lock<std::mutex> lk(mu_);
  std::promise<ApplyResult> promise;
  auto fut = promise.get_future();
  if (shutting_down_) {
    promise.set_value({ProposeErr::kShutdown, "", 0});
    return fut;
  }
  if (role_ != Role::kLeader) {
    promise.set_value({ProposeErr::kNotLeader, "", leader_id_});
    return fut;
  }
  Barrier b;
  b.seq = ++op_seq_;  // only AE rounds *sent after this point* count
  // ReadIndex (thesis §6.4): the read index is the current commit index, but
  // never below the term-opening no-op — a fresh leader must first commit an
  // entry of its own term before its commit index is provably up to date.
  b.read_index = std::max(commit_, noop_index_);
  b.promise = std::move(promise);
  barriers_.push_back(std::move(b));
  CheckBarriersLocked();   // single-node clusters confirm instantly
  repl_cv_.notify_all();   // trigger an immediate heartbeat round
  return fut;
}

bool Raft::IsLeader() const {
  std::lock_guard<std::mutex> l(mu_);
  return role_ == Role::kLeader;
}

Raft::Info Raft::GetInfo() const {
  std::lock_guard<std::mutex> l(mu_);
  Info i;
  i.role = role_;
  i.term = term_;
  i.leader_id = leader_id_;
  for (const auto& p : opts_.peers)
    if (p.id == leader_id_) i.leader_client_addr = p.client_addr;
  i.commit_index = commit_;
  i.applied_index = applied_;
  i.last_log_index = log_.last_index();
  i.snapshot_index = log_.base_index();
  i.log_entries = log_.entry_count();
  return i;
}

// ---------------------------------------------------------------------------
// Elections
// ---------------------------------------------------------------------------

void Raft::TickerLoop() {
  while (true) {
    std::this_thread::sleep_for(std::chrono::milliseconds(opts_.tick_ms));
    std::unique_lock<std::mutex> lk(mu_);
    if (shutting_down_) return;

    if (role_ == Role::kLeader) {
      // CheckQuorum: a leader partitioned from a majority steps down instead
      // of accepting writes (or read barriers) that can never commit.
      auto horizon = Clock::now() - std::chrono::milliseconds(opts_.election_timeout_max_ms * 2);
      uint64_t alive = 1;
      for (auto& [id, p] : peers_)
        if (p.last_resp > horizon) alive++;
      if (alive < QuorumSize()) StepDownLocked(term_, 0, "lost quorum (CheckQuorum)");
      continue;
    }

    if (Clock::now() >= election_deadline_) {
      StartCampaignLocked(opts_.pre_vote);
    }
  }
}

void Raft::StartCampaignLocked(bool pre_vote) {
  ResetElectionDeadlineLocked();
  uint64_t campaign_term = term_ + 1;

  if (!pre_vote) {
    role_ = Role::kCandidate;
    term_ = campaign_term;
    voted_for_ = opts_.id;
    leader_id_ = 0;
    PersistHardStateLocked();  // vote for self is durable before soliciting
  }

  auto round = std::make_shared<VoteRound>();
  round->term = campaign_term;
  round->pre_vote = pre_vote;
  vote_round_ = round;

  if (peers_.empty()) {  // single-node cluster
    if (pre_vote) {
      StartCampaignLocked(false);
    } else {
      BecomeLeaderLocked();
    }
    return;
  }

  RequestVoteReq req;
  req.term = campaign_term;
  req.candidate_id = opts_.id;
  req.last_log_index = log_.last_index();
  req.last_log_term = log_.last_term();
  req.pre_vote = pre_vote;

  MLOG_DEBUG("raft %u: %s at term %" PRIu64, opts_.id,
             pre_vote ? "pre-vote" : "campaigning", campaign_term);

  for (auto& [pid, p] : peers_) {
    inflight_rpcs_++;
    std::thread([this, pid, req, round] {
      RequestVoteResp resp;
      bool ok = transport_->SendRequestVote(pid, req, &resp, opts_.rpc_timeout_ms);
      std::unique_lock<std::mutex> lk(mu_);
      inflight_rpcs_--;
      idle_cv_.notify_all();
      if (shutting_down_ || !ok) return;
      if (resp.term > term_) {
        StepDownLocked(resp.term, 0, "higher term in vote response");
        return;
      }
      if (round->done || round != vote_round_) return;  // stale round
      // Round validity: for pre-vote we must still be at term round->term-1;
      // for a real vote we must still be the candidate of round->term.
      if (round->pre_vote) {
        if (term_ != round->term - 1 || role_ == Role::kLeader) return;
      } else {
        if (role_ != Role::kCandidate || term_ != round->term) return;
      }
      if (!resp.vote_granted) return;
      round->granted++;
      if (round->granted >= static_cast<int>(QuorumSize())) {
        round->done = true;
        if (round->pre_vote) {
          StartCampaignLocked(false);  // majority reachable: real election
        } else {
          BecomeLeaderLocked();
        }
      }
    }).detach();
  }
}

void Raft::HandleRequestVote(const RequestVoteReq& req, RequestVoteResp* resp) {
  std::unique_lock<std::mutex> lk(mu_);
  resp->vote_granted = false;
  if (shutting_down_) {
    resp->term = term_;
    return;
  }

  if (req.pre_vote) {
    // PreVote: grant without changing any state. Leader stickiness: refuse
    // while we are in contact with a live leader — or ARE the leader — so a
    // rejoining node cannot depose a healthy leader (§9.6). If we are in
    // fact a stale leader, CheckQuorum demotes us within ~2 election
    // timeouts and we grant normally afterwards, so liveness is preserved.
    bool leader_fresh =
        role_ == Role::kLeader ||
        (leader_id_ != 0 && (Clock::now() - last_leader_contact_) <
                                std::chrono::milliseconds(opts_.election_timeout_min_ms));
    resp->vote_granted = !leader_fresh && req.term > term_ &&
                         LogUpToDateLocked(req.last_log_term, req.last_log_index);
    resp->term = term_;
    return;
  }

  if (req.term < term_) {
    resp->term = term_;
    return;
  }
  if (req.term > term_) {
    StepDownLocked(req.term, 0, "higher term in RequestVote");
  }
  // §5.2: at most one vote per term, first-come-first-served, and only for
  // candidates whose log is at least as up-to-date (§5.4.1).
  if ((voted_for_ == 0 || voted_for_ == req.candidate_id) &&
      LogUpToDateLocked(req.last_log_term, req.last_log_index)) {
    voted_for_ = req.candidate_id;
    PersistHardStateLocked();  // durable before granting
    ResetElectionDeadlineLocked();
    resp->vote_granted = true;
  }
  resp->term = term_;
}

// ---------------------------------------------------------------------------
// Log replication
// ---------------------------------------------------------------------------

void Raft::HandleAppendEntries(const AppendEntriesReq& req, AppendEntriesResp* resp) {
  std::unique_lock<std::mutex> lk(mu_);
  resp->term = term_;
  resp->success = false;
  resp->conflict_index = 0;
  resp->conflict_term = 0;

  if (shutting_down_) return;
  if (req.term < term_) return;  // stale leader
  if (req.term > term_ || role_ != Role::kFollower) {
    StepDownLocked(req.term, req.leader_id, "AppendEntries from current leader");
  }
  resp->term = term_;
  leader_id_ = req.leader_id;
  last_leader_contact_ = Clock::now();
  ResetElectionDeadlineLocked();

  if (installing_snapshot_) return;  // busy; leader retries after a beat

  // Log consistency check (§5.3).
  if (req.prev_log_index > log_.last_index()) {
    resp->conflict_index = log_.last_index() + 1;  // log too short
    return;
  }
  uint64_t prev = req.prev_log_index;
  size_t skip = 0;
  if (prev < log_.base_index()) {
    // Everything at or below base is covered by our snapshot, which is
    // committed state and therefore matches the leader (§5.4.3 safety).
    skip = std::min<uint64_t>(log_.base_index() - prev, req.entries.size());
    prev = log_.base_index();
  } else {
    uint64_t local_term = log_.TermAt(prev);
    if (local_term != req.prev_log_term) {
      // Accelerated backtracking: report the whole conflicting term.
      resp->conflict_term = local_term;
      uint64_t first = log_.FirstIndexOfTerm(local_term);
      resp->conflict_index = first ? first : prev;
      return;
    }
  }

  // Append, truncating only on a real conflict. A duplicate or reordered
  // (stale) AppendEntries must NOT truncate — that could drop entries a
  // newer RPC already appended and un-commit acknowledged data.
  std::vector<LogEntry> to_append;
  for (size_t i = skip; i < req.entries.size(); i++) {
    const LogEntry& e = req.entries[i];
    if (e.index <= log_.last_index()) {
      if (log_.TermAt(e.index) == e.term) continue;  // already have it
      Status s = log_.TruncateSuffix(e.index);       // real conflict
      if (!s.ok()) {
        MLOG_ERROR("raft %u: truncate failed: %s", opts_.id, s.ToString().c_str());
        return;
      }
      // Truncation can never touch committed entries (Raft safety);
      // assert the invariant rather than trust it silently.
      if (e.index <= commit_) {
        MLOG_ERROR("raft %u: FATAL conflict at committed index %" PRIu64, opts_.id, e.index);
        return;
      }
    }
    to_append.push_back(e);
  }
  if (!to_append.empty()) {
    log_.AppendVolatile(std::move(to_append));
    // Persist BEFORE acknowledging: once we reply success, the leader may
    // count us toward commit; losing these entries would lose quorum data.
    // The fsync runs outside the mutex so a concurrent AppendEntries can
    // append (and share the next fsync); the generation check makes sure we
    // never ack entries a concurrent truncation removed.
    RaftLog::PersistBatch batch;
    log_.PreparePersist(&batch);
    uint64_t want = batch.upto;
    lk.unlock();
    uint64_t durable = 0;
    Status s = log_.CommitPersist(batch, &durable);
    lk.lock();
    if (!s.ok()) {
      MLOG_ERROR("raft %u: log persist failed: %s", opts_.id, s.ToString().c_str());
      return;
    }
    if (durable < want || shutting_down_) return;  // invalidated mid-flight; no ack
    resp->term = term_;  // may have advanced while unlocked
  }

  uint64_t last_new = req.prev_log_index + req.entries.size();
  if (req.leader_commit > commit_) {
    commit_ = std::min(req.leader_commit, last_new);
    apply_cv_.notify_all();
  }
  resp->success = true;
  resp->match_index = last_new;
}

void Raft::PersisterLoop() {
  std::unique_lock<std::mutex> lk(mu_);
  while (!shutting_down_) {
    if (log_.durable_index() >= log_.last_index()) {
      persist_cv_.wait(lk);
      continue;
    }
    // Group commit: snapshot the volatile tail under the lock, then write +
    // fsync WITHOUT it — everything proposed while this fsync is in flight
    // accumulates and rides the next one. Only after its own fsync does the
    // leader count itself toward the commit quorum.
    RaftLog::PersistBatch batch;
    log_.PreparePersist(&batch);
    lk.unlock();
    uint64_t durable = 0;
    Status s = log_.CommitPersist(batch, &durable);
    lk.lock();
    if (!s.ok()) {
      MLOG_ERROR("raft %u: persister: %s", opts_.id, s.ToString().c_str());
      persist_cv_.wait_for(lk, std::chrono::milliseconds(100));
      continue;
    }
    AdvanceCommitLocked();
  }
}

void Raft::ReplicatorLoop(uint32_t peer_id) {
  std::unique_lock<std::mutex> lk(mu_);
  Peer& p = peers_.at(peer_id);
  while (!shutting_down_) {
    if (role_ != Role::kLeader) {
      repl_cv_.wait(lk);
      continue;
    }

    if (p.next <= log_.base_index()) {
      // Follower is behind our compacted prefix: ship the snapshot.
      if (!SendSnapshotLocked(p, lk)) {
        repl_cv_.wait_for(lk, std::chrono::milliseconds(opts_.heartbeat_ms));
      }
      continue;
    }

    AppendEntriesReq req;
    req.term = term_;
    req.leader_id = opts_.id;
    req.prev_log_index = p.next - 1;
    req.prev_log_term = log_.TermAt(req.prev_log_index);
    log_.Slice(p.next, opts_.max_entries_per_append, opts_.max_bytes_per_append, &req.entries);
    req.leader_commit = commit_;
    uint64_t sent_seq = ++op_seq_;
    uint64_t sent_term = term_;

    lk.unlock();
    AppendEntriesResp resp;
    bool ok = transport_->SendAppendEntries(peer_id, req, &resp, opts_.rpc_timeout_ms);
    lk.lock();

    if (shutting_down_) return;
    if (!ok || role_ != Role::kLeader || term_ != sent_term) {
      if (!ok) repl_cv_.wait_for(lk, std::chrono::milliseconds(opts_.heartbeat_ms));
      continue;
    }
    if (resp.term > term_) {
      StepDownLocked(resp.term, 0, "higher term in AppendEntries response");
      continue;
    }

    p.last_resp = Clock::now();
    p.ack_seq = std::max(p.ack_seq, sent_seq);
    CheckBarriersLocked();

    if (resp.success) {
      // max() guards against stale/reordered responses regressing progress.
      p.match = std::max(p.match, resp.match_index);
      p.next = p.match + 1;
      AdvanceCommitLocked();
      if (log_.last_index() >= p.next) continue;  // more to pipeline, no wait
    } else if (resp.conflict_index == 0 && resp.conflict_term == 0) {
      // Follower busy (installing snapshot); retry after a beat.
    } else {
      // Accelerated backtracking (mirrors the follower side): if we also
      // have entries of conflict_term, resume right after our last one;
      // otherwise skip the follower's whole run of that term.
      uint64_t nxt;
      if (resp.conflict_term != 0) {
        uint64_t last_of_term = log_.LastIndexOfTerm(resp.conflict_term);
        nxt = last_of_term ? last_of_term + 1 : resp.conflict_index;
      } else {
        nxt = resp.conflict_index;
      }
      if (nxt == 0) nxt = 1;
      p.next = std::min(nxt, req.prev_log_index);  // always make progress
      if (p.next < 1) p.next = 1;
      continue;  // retry immediately with the adjusted next
    }

    repl_cv_.wait_for(lk, std::chrono::milliseconds(opts_.heartbeat_ms));
  }
}

// ---------------------------------------------------------------------------
// Apply loop
// ---------------------------------------------------------------------------

void Raft::ApplierLoop() {
  std::unique_lock<std::mutex> lk(mu_);
  while (!shutting_down_) {
    // Resolve read barriers that are confirmed and fully applied.
    while (!barriers_.empty() && barriers_.front().confirmed &&
           barriers_.front().read_index <= applied_) {
      barriers_.front().promise.set_value({ProposeErr::kOk, "", opts_.id});
      barriers_.pop_front();
    }

    if (commit_ <= applied_ || installing_snapshot_ || snapshotting_) {
      apply_cv_.wait(lk);
      continue;
    }

    // Batch committed entries into one state-machine call (one WriteBatch,
    // one engine group commit).
    uint64_t from = applied_ + 1;
    uint64_t to = std::min(commit_, applied_ + 256);
    std::vector<LogEntry> batch;
    batch.reserve(to - from + 1);
    for (uint64_t i = from; i <= to; i++) batch.push_back(log_.At(i));

    applying_ = true;
    lk.unlock();
    std::vector<std::string> results = hooks_.apply(batch);
    lk.lock();
    applying_ = false;
    idle_cv_.notify_all();

    applied_ = to;
    for (uint64_t i = from; i <= to; i++) {
      auto it = pending_.find(i);
      if (it == pending_.end()) continue;
      const LogEntry& e = batch[i - from];
      if (it->second.term == e.term) {
        std::string r = (i - from) < results.size() ? std::move(results[i - from]) : "";
        it->second.promise.set_value({ProposeErr::kOk, std::move(r), opts_.id});
      } else {
        // A different entry ended up at this index: the original proposal
        // was overwritten by a newer leader.
        it->second.promise.set_value({ProposeErr::kNotLeader, "", leader_id_});
      }
      pending_.erase(it);
    }

    MaybeSnapshotLocked(lk);
  }
}

void Raft::MaybeSnapshotLocked(std::unique_lock<std::mutex>& lk) {
  if (log_.entry_count() <= opts_.snapshot_threshold_entries) return;
  if (snapshotting_ || installing_snapshot_) return;

  snapshotting_ = true;
  uint64_t idx = applied_;
  uint64_t tm = log_.TermAt(idx);
  char name[128];
  snprintf(name, sizeof(name), "/snap/snap-%" PRIu64 "-%" PRIu64 ".bin", idx, tm);
  std::string dest = opts_.data_dir + name;
  std::string old_path = snap_path_;

  lk.unlock();  // checkpoint + pack runs without blocking raft
  Status s = hooks_.save_snapshot(idx, dest);
  lk.lock();
  snapshotting_ = false;
  idle_cv_.notify_all();

  if (!s.ok()) {
    MLOG_ERROR("raft %u: snapshot at %" PRIu64 " failed: %s", opts_.id, idx, s.ToString().c_str());
    return;
  }
  snap_index_ = idx;
  snap_term_ = tm;
  snap_path_ = dest;
  s = log_.CompactPrefix(idx, tm);
  if (!s.ok()) {
    MLOG_ERROR("raft %u: log compaction failed: %s", opts_.id, s.ToString().c_str());
    return;
  }
  if (!old_path.empty() && old_path != dest) env::RemoveFile(old_path);
  MLOG_INFO("raft %u: snapshot@%" PRIu64 " term=%" PRIu64 ", log compacted to %zu entries",
            opts_.id, idx, tm, log_.entry_count());
}

// ---------------------------------------------------------------------------
// Snapshot transfer
// ---------------------------------------------------------------------------

bool Raft::SendSnapshotLocked(Peer& p, std::unique_lock<std::mutex>& lk) {
  // Invariant: base_index > 0 implies a pack exists (created before the
  // compaction that raised base). If it is somehow missing, take one now.
  if (snap_path_.empty() || snap_index_ < log_.base_index()) {
    if (snapshotting_) return false;  // someone else is producing one
    snapshotting_ = true;
    uint64_t idx = applied_;
    uint64_t tm = log_.TermAt(idx);
    char name[128];
    snprintf(name, sizeof(name), "/snap/snap-%" PRIu64 "-%" PRIu64 ".bin", idx, tm);
    std::string dest = opts_.data_dir + name;
    lk.unlock();
    Status s = hooks_.save_snapshot(idx, dest);
    lk.lock();
    snapshotting_ = false;
    idle_cv_.notify_all();
    apply_cv_.notify_all();  // applier may be gated on snapshotting_
    if (!s.ok() || role_ != Role::kLeader) return false;
    snap_index_ = idx;
    snap_term_ = tm;
    snap_path_ = dest;
  }

  uint64_t snap_index = snap_index_, snap_term = snap_term_;
  std::string path = snap_path_;
  uint64_t sent_term = term_;
  int64_t total = env::FileSize(path);
  if (total < 0) return false;

  std::string data;
  Status s = Status::OK();
  {
    lk.unlock();
    s = env::ReadFileToString(path, &data);  // packs are modest; simple > mmap
    lk.lock();
  }
  if (!s.ok() || role_ != Role::kLeader || term_ != sent_term) return false;

  uint64_t offset = 0;
  while (offset < data.size()) {
    InstallSnapshotReq req;
    req.term = sent_term;
    req.leader_id = opts_.id;
    req.last_included_index = snap_index;
    req.last_included_term = snap_term;
    req.offset = offset;
    size_t n = std::min(opts_.snapshot_chunk_bytes, data.size() - offset);
    req.data = data.substr(offset, n);
    req.done = (offset + n == data.size());

    lk.unlock();
    InstallSnapshotResp resp;
    bool ok = transport_->SendInstallSnapshot(p.info.id, req, &resp, opts_.rpc_timeout_ms * 5);
    lk.lock();

    if (shutting_down_ || !ok || role_ != Role::kLeader || term_ != sent_term) return false;
    if (resp.term > term_) {
      StepDownLocked(resp.term, 0, "higher term in InstallSnapshot response");
      return false;
    }
    p.last_resp = Clock::now();
    if (resp.next_offset != offset + n) {
      offset = resp.next_offset;  // follower asked for a resync
      if (offset > data.size()) return false;
      continue;
    }
    offset += n;
  }

  p.match = std::max(p.match, snap_index);
  p.next = snap_index + 1;
  AdvanceCommitLocked();
  MLOG_INFO("raft %u: snapshot@%" PRIu64 " installed on peer %u", opts_.id, snap_index,
            p.info.id);
  return true;
}

void Raft::HandleInstallSnapshot(const InstallSnapshotReq& req, InstallSnapshotResp* resp) {
  std::unique_lock<std::mutex> lk(mu_);
  resp->term = term_;
  resp->next_offset = 0;

  if (shutting_down_) return;
  if (req.term < term_) return;
  if (req.term > term_ || role_ != Role::kFollower) {
    StepDownLocked(req.term, req.leader_id, "InstallSnapshot from current leader");
  }
  resp->term = term_;
  leader_id_ = req.leader_id;
  last_leader_contact_ = Clock::now();
  ResetElectionDeadlineLocked();

  const std::string incoming = opts_.data_dir + "/incoming.snap";

  // Already covered by our state: swallow the transfer without installing.
  if (req.last_included_index <= applied_) {
    resp->next_offset = req.offset + req.data.size();
    return;
  }

  if (req.offset == 0) {
    if (incoming_fd_ >= 0) ::close(incoming_fd_);
    incoming_fd_ = ::open(incoming.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    incoming_offset_ = 0;
    if (incoming_fd_ < 0) return;
  }
  if (incoming_fd_ < 0 || req.offset != incoming_offset_) {
    resp->next_offset = incoming_offset_;  // ask the leader to resync
    return;
  }
  const char* ptr = req.data.data();
  size_t left = req.data.size();
  while (left > 0) {
    ssize_t n = ::write(incoming_fd_, ptr, left);
    if (n < 0) return;
    ptr += n;
    left -= n;
  }
  incoming_offset_ += req.data.size();
  resp->next_offset = incoming_offset_;
  if (!req.done) return;

  ::fsync(incoming_fd_);
  ::close(incoming_fd_);
  incoming_fd_ = -1;

  // Quiesce the applier, then swap the state machine underneath raft.
  installing_snapshot_ = true;
  while ((applying_ || snapshotting_) && !shutting_down_) idle_cv_.wait(lk);
  if (shutting_down_) {
    installing_snapshot_ = false;
    return;
  }
  uint64_t idx = req.last_included_index, tm = req.last_included_term;
  lk.unlock();
  Status s = hooks_.load_snapshot(incoming, idx);
  lk.lock();
  installing_snapshot_ = false;
  idle_cv_.notify_all();

  if (!s.ok()) {
    MLOG_ERROR("raft %u: snapshot install failed: %s", opts_.id, s.ToString().c_str());
    env::RemoveFile(incoming);
    return;  // leader will notice no progress and resend
  }

  // The paper keeps a matching log suffix if one exists; we take the simple
  // route and reset — the leader replays anything after the snapshot.
  s = log_.Reset(idx, tm);
  if (!s.ok()) {
    MLOG_ERROR("raft %u: log reset failed: %s", opts_.id, s.ToString().c_str());
    return;
  }
  applied_ = idx;
  commit_ = std::max(commit_, idx);

  // Keep the pack: if this node later becomes leader it can serve it.
  char name[128];
  snprintf(name, sizeof(name), "/snap/snap-%" PRIu64 "-%" PRIu64 ".bin", idx, tm);
  std::string dest = opts_.data_dir + name;
  if (::rename(incoming.c_str(), dest.c_str()) == 0) {
    if (!snap_path_.empty() && snap_path_ != dest) env::RemoveFile(snap_path_);
    snap_index_ = idx;
    snap_term_ = tm;
    snap_path_ = dest;
  }
  apply_cv_.notify_all();
  MLOG_INFO("raft %u: installed snapshot@%" PRIu64 " term=%" PRIu64, opts_.id, idx, tm);
}

}  // namespace raft
}  // namespace minietcd
