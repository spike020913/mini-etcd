#pragma once

// Client for the mini-etcd KV API: any endpoint accepts requests, non-leader
// nodes answer NOT_LEADER with a leader hint, and this client follows hints
// (and rotates endpoints on unavailability) with bounded retries.
//
// Sessions: each Client instance carries a random 64-bit client_id and a
// monotonically increasing seq per mutation. If a Put/Delete times out and
// is retried, the server-side session table recognizes the (client_id, seq)
// pair and returns the original result instead of re-executing — the classic
// "retried write applied twice" problem is handled server-side.

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "kv.grpc.pb.h"

namespace minietcd {
namespace client {

struct ClientOptions {
  int rpc_timeout_ms = 6000;   // per attempt (server propose timeout + margin)
  int max_attempts = 8;
  int retry_backoff_ms = 150;  // grows linearly per attempt
  bool linearizable_reads = true;
};

class Client {
 public:
  explicit Client(std::vector<std::string> endpoints, ClientOptions opts = {})
      : endpoints_(std::move(endpoints)), opts_(opts) {
    std::random_device rd;
    client_id_ = (static_cast<uint64_t>(rd()) << 32) ^ rd() ^
                 std::chrono::steady_clock::now().time_since_epoch().count();
  }

  // ---- operations; all return "" on success, else an error string ----

  std::string Put(const std::string& key, const std::string& value) {
    PutRequest req;
    req.set_key(key);
    req.set_value(value);
    req.set_client_id(client_id_);
    req.set_seq(++seq_);
    PutResponse resp;
    return Call(
        [&](KV::Stub* stub, grpc::ClientContext* ctx) { return stub->Put(ctx, req, &resp); },
        [&] { return resp.error(); });
  }

  std::string Delete(const std::string& key) {
    DeleteRequest req;
    req.set_key(key);
    req.set_client_id(client_id_);
    req.set_seq(++seq_);
    DeleteResponse resp;
    return Call(
        [&](KV::Stub* stub, grpc::ClientContext* ctx) { return stub->Delete(ctx, req, &resp); },
        [&] { return resp.error(); });
  }

  std::string Get(const std::string& key, std::string* value, bool* found) {
    GetRequest req;
    req.set_key(key);
    req.set_mode(opts_.linearizable_reads ? LINEARIZABLE : SERIALIZABLE);
    GetResponse resp;
    std::string err = Call(
        [&](KV::Stub* stub, grpc::ClientContext* ctx) { return stub->Get(ctx, req, &resp); },
        [&] { return resp.error(); });
    if (err.empty()) {
      *found = resp.found();
      if (resp.found()) *value = resp.value();
    }
    return err;
  }

  std::string Range(const std::string& start, const std::string& end, uint32_t limit,
                    std::vector<std::pair<std::string, std::string>>* kvs, bool* more) {
    RangeRequest req;
    req.set_start(start);
    req.set_end(end);
    req.set_limit(limit);
    req.set_mode(opts_.linearizable_reads ? LINEARIZABLE : SERIALIZABLE);
    RangeResponse resp;
    std::string err = Call(
        [&](KV::Stub* stub, grpc::ClientContext* ctx) { return stub->Range(ctx, req, &resp); },
        [&] { return resp.error(); });
    if (err.empty()) {
      kvs->clear();
      for (const auto& kv : resp.kvs()) kvs->emplace_back(kv.key(), kv.value());
      *more = resp.more();
    }
    return err;
  }

  // Direct, no redirect: status of one specific endpoint.
  bool StatusOf(const std::string& endpoint, StatusResponse* resp, int timeout_ms = 1000) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms));
    StatusRequest req;
    return Stub(endpoint)->Status(&ctx, req, resp).ok();
  }

  const std::vector<std::string>& endpoints() const { return endpoints_; }
  std::string current_target() const { return target_; }

 private:
  KV::Stub* Stub(const std::string& addr) {
    auto it = stubs_.find(addr);
    if (it != stubs_.end()) return it->second.get();
    auto channel = grpc::CreateChannel(addr, grpc::InsecureChannelCredentials());
    auto stub = KV::NewStub(channel);
    KV::Stub* raw = stub.get();
    stubs_[addr] = std::move(stub);
    return raw;
  }

  // Retry loop: transport failure / UNAVAILABLE -> rotate endpoint;
  // NOT_LEADER -> follow the hint; TIMEOUT -> retry same target (the retry
  // is deduplicated server-side).
  template <typename Rpc, typename GetErr>
  std::string Call(Rpc rpc, GetErr get_err) {
    if (target_.empty()) target_ = endpoints_[0];
    std::string last = "unavailable";
    for (int attempt = 0; attempt < opts_.max_attempts; attempt++) {
      if (attempt > 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(opts_.retry_backoff_ms * attempt));

      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(opts_.rpc_timeout_ms));
      grpc::Status st = rpc(Stub(target_), &ctx);
      if (!st.ok()) {
        last = "transport: " + st.error_message();
        Rotate();
        continue;
      }
      const ErrorInfo& err = get_err();
      switch (err.code()) {
        case ErrorInfo::OK:
          return "";
        case ErrorInfo::NOT_LEADER:
        case ErrorInfo::UNAVAILABLE:
          last = err.message();
          if (!err.leader_addr().empty()) {
            target_ = err.leader_addr();  // follow the hint
          } else {
            Rotate();
          }
          continue;
        case ErrorInfo::TIMEOUT:
          last = err.message();
          continue;  // same target; dedup makes the retry safe
        default:
          return "server error: " + err.message();
      }
    }
    return "giving up after " + std::to_string(opts_.max_attempts) + " attempts: " + last;
  }

  void Rotate() {
    rr_ = (rr_ + 1) % endpoints_.size();
    target_ = endpoints_[rr_];
  }

  std::vector<std::string> endpoints_;
  ClientOptions opts_;
  std::map<std::string, std::unique_ptr<KV::Stub>> stubs_;
  std::string target_;
  size_t rr_ = 0;
  uint64_t client_id_ = 0;
  uint64_t seq_ = 0;
};

}  // namespace client
}  // namespace minietcd
