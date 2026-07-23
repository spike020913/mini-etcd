#pragma once

// Raft consensus core: leader election (with PreVote), log replication,
// commitment, snapshotting and linearizable read barriers (ReadIndex).
//
// Thread model (all state guarded by one mutex; IO ordering documented at
// each call site):
//   - ticker:      election timeouts, leader CheckQuorum
//   - persister:   group-commits proposed entries to the raft log (leader
//                  counts itself toward quorum only up to durable_index)
//   - replicator:  one per peer; AppendEntries pipeline, heartbeats,
//                  conflict backtracking, snapshot transfer
//   - applier:     feeds committed entries to the state machine in batches,
//                  resolves client futures and read barriers, triggers
//                  snapshot + log compaction
//   - RPC ingress: HandleRequestVote / HandleAppendEntries /
//                  HandleInstallSnapshot called by the transport layer
//
// Correctness notes are inline where each rule of the paper is enforced;
// docs/DESIGN.md has the narrative version.

#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "common/status.h"
#include "raft/messages.h"
#include "raft/raft_log.h"
#include "raft/transport.h"

namespace minietcd {
namespace raft {

struct PeerInfo {
  uint32_t id = 0;
  std::string raft_addr;    // peer-to-peer RPC endpoint
  std::string client_addr;  // client endpoint (returned in leader hints)
};

struct RaftOptions {
  uint32_t id = 0;
  std::vector<PeerInfo> peers;  // full cluster membership, including self
  std::string data_dir;

  int election_timeout_min_ms = 300;  // randomized in [min, max)
  int election_timeout_max_ms = 600;
  int heartbeat_ms = 100;
  int rpc_timeout_ms = 1000;
  int tick_ms = 10;

  bool pre_vote = true;  // PreVote (thesis §9.6): rejoining nodes don't
                         // disrupt a healthy leader with term inflation
  bool fsync = true;     // raft-log fsync (durability source of truth)

  uint64_t snapshot_threshold_entries = 50000;  // compact log beyond this
  size_t max_entries_per_append = 512;
  size_t max_bytes_per_append = 1 << 20;
  size_t snapshot_chunk_bytes = 1 << 20;
};

enum class ProposeErr { kOk = 0, kNotLeader, kTimeout, kShutdown };

struct ApplyResult {
  ProposeErr err = ProposeErr::kOk;
  std::string value;        // state-machine result for proposals
  uint32_t leader_hint = 0; // best-effort redirect target on kNotLeader
};

// The replicated state machine, supplied by the embedding server.
struct StateMachineHooks {
  // Apply a batch of committed entries in order; returns one result string
  // per entry. MUST be deterministic and MUST record the applied index
  // atomically with the mutations (exactly-once across restarts).
  std::function<std::vector<std::string>(const std::vector<LogEntry>&)> apply;
  // Persist a snapshot of the state up to applied_index into a single packed
  // file at dest_packed_file.
  std::function<Status(uint64_t applied_index, const std::string& dest_packed_file)> save_snapshot;
  // Replace the state machine content from a packed snapshot file.
  std::function<Status(const std::string& packed_file, uint64_t last_included_index)>
      load_snapshot;
  // Recovered applied index (engine-durable), consulted once at startup.
  std::function<uint64_t()> applied_index;
};

class Raft {
 public:
  enum class Role { kFollower, kCandidate, kLeader };

  Raft(RaftOptions opts, Transport* transport, StateMachineHooks hooks);
  ~Raft();

  Status Start();
  void Shutdown();

  // Replicate a command; the future resolves once it is committed AND
  // applied (with the state machine's result), or fails with kNotLeader /
  // kShutdown. The caller enforces its own wait timeout.
  std::future<ApplyResult> Propose(std::string command);

  // Linearizable read barrier (ReadIndex): resolves kOk once this node has
  // (a) confirmed it is still leader with a quorum round newer than this
  // call, and (b) applied everything committed as of the call. Reading the
  // state machine after that is linearizable.
  std::future<ApplyResult> ReadBarrier();

  // RPC ingress (thread-safe).
  void HandleRequestVote(const RequestVoteReq& req, RequestVoteResp* resp);
  void HandleAppendEntries(const AppendEntriesReq& req, AppendEntriesResp* resp);
  void HandleInstallSnapshot(const InstallSnapshotReq& req, InstallSnapshotResp* resp);

  struct Info {
    Role role = Role::kFollower;
    uint64_t term = 0;
    uint32_t leader_id = 0;
    std::string leader_client_addr;
    uint64_t commit_index = 0, applied_index = 0, last_log_index = 0;
    uint64_t snapshot_index = 0;
    uint64_t log_entries = 0;
  };
  Info GetInfo() const;
  bool IsLeader() const;
  static const char* RoleName(Role r) {
    switch (r) {
      case Role::kLeader: return "leader";
      case Role::kCandidate: return "candidate";
      default: return "follower";
    }
  }

 private:
  using Clock = std::chrono::steady_clock;

  struct Peer {
    PeerInfo info;
    uint64_t next = 1, match = 0;
    uint64_t ack_seq = 0;             // newest op_seq_ this peer has ACKed
    Clock::time_point last_resp{};    // for leader CheckQuorum
    std::thread replicator;
  };

  struct PendingProposal {
    uint64_t term;
    std::promise<ApplyResult> promise;
  };

  struct Barrier {
    uint64_t seq;         // op_seq_ at registration; quorum must ack >= this
    uint64_t read_index;  // applied_ must reach this before resolving
    bool confirmed = false;
    std::promise<ApplyResult> promise;
  };

  struct VoteRound {
    uint64_t term;      // the term being campaigned for
    bool pre_vote;
    int granted = 1;    // self
    bool done = false;
  };

  // All Locked() methods require mu_ held.
  void TickerLoop();
  void PersisterLoop();
  void ApplierLoop();
  void ReplicatorLoop(uint32_t peer_id);

  void ResetElectionDeadlineLocked();
  void StartCampaignLocked(bool pre_vote);
  void BecomeLeaderLocked();
  void StepDownLocked(uint64_t term, uint32_t leader_id, const char* why);
  void PersistHardStateLocked();
  bool LogUpToDateLocked(uint64_t last_term, uint64_t last_index) const;
  void AdvanceCommitLocked();
  void CheckBarriersLocked();
  void FailWaitersLocked(ProposeErr err);
  void MaybeSnapshotLocked(std::unique_lock<std::mutex>& lk);
  bool SendSnapshotLocked(Peer& p, std::unique_lock<std::mutex>& lk);
  uint64_t QuorumSize() const { return (peers_.size() + 1) / 2 + 1; }

  const RaftOptions opts_;
  Transport* const transport_;
  StateMachineHooks hooks_;

  mutable std::mutex mu_;
  std::condition_variable repl_cv_, apply_cv_, persist_cv_, idle_cv_;

  Role role_ = Role::kFollower;
  uint64_t term_ = 0;
  uint32_t voted_for_ = 0;
  uint32_t leader_id_ = 0;
  RaftLog log_;
  uint64_t commit_ = 0, applied_ = 0;
  uint64_t noop_index_ = 0;  // index of this leader's term-opening no-op

  std::map<uint32_t, Peer> peers_;  // excludes self
  Clock::time_point election_deadline_{}, last_leader_contact_{};
  std::shared_ptr<VoteRound> vote_round_;

  std::map<uint64_t, PendingProposal> pending_;  // by log index
  std::deque<Barrier> barriers_;
  uint64_t op_seq_ = 0;  // monotonically increasing AppendEntries round id

  // Latest local snapshot (pack file served to lagging followers).
  uint64_t snap_index_ = 0, snap_term_ = 0;
  std::string snap_path_;

  // Incoming snapshot transfer state (follower side).
  int incoming_fd_ = -1;
  uint64_t incoming_offset_ = 0;
  bool installing_snapshot_ = false;
  bool applying_ = false;
  bool snapshotting_ = false;

  std::mt19937 rng_;
  bool started_ = false;
  bool shutting_down_ = false;
  int inflight_rpcs_ = 0;  // detached election RPCs
  std::thread ticker_, persister_, applier_;
};

}  // namespace raft
}  // namespace minietcd
