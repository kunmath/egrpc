// egrpc grpcpp shim — grpc::ClientContext (design §4.5, §5.7): deadline,
// initial metadata, wait_for_ready, thread-safe TryCancel, and post-call
// access to server metadata. Metadata storage is only written on the caller's
// thread (never the EventThread); TryCancel() is safe from any thread and
// works both before the RPC starts and mid-flight.
#pragma once

#include <grpc/impl/compression_types.h>
#include <grpcpp/impl/channel_interface.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/string_ref.h>

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

namespace grpc {

class Channel;
namespace internal {
class ClientStreamRawImpl;
class ClientContextAccess;
}  // namespace internal

class ClientContext {
 public:
  ClientContext() = default;

  ClientContext(const ClientContext&) = delete;
  ClientContext& operator=(const ClientContext&) = delete;

  // Absolute deadline; enforced locally by the channel's EventThread timer
  // (including while queued) and encoded as the grpc-timeout header (§5.1,
  // §5.6). An already-expired deadline fails immediately with
  // DEADLINE_EXCEEDED before anything is queued. Accepts system_clock (as
  // upstream) or any other std::chrono clock (e.g. steady_clock, which is
  // immune to wall-clock NTP jumps on embedded devices).
  void set_deadline(const std::chrono::system_clock::time_point& deadline) {
    deadline_ = deadline;
    steady_deadline_.reset();
  }

  template <typename Clock, typename Duration>
  void set_deadline(const std::chrono::time_point<Clock, Duration>& deadline) {
    using SteadyTp = std::chrono::steady_clock::time_point;
    using SysTp = std::chrono::system_clock::time_point;
    using SysDur = std::chrono::system_clock::duration;
    const SteadyTp steady_tp = internal::ToSteadyDeadline(deadline);
    steady_deadline_ = steady_tp;
    if (steady_tp == SteadyTp::max()) {
      deadline_ = SysTp::max();
      return;
    }
    const SteadyTp steady_now = std::chrono::steady_clock::now();
    const SysTp sys_now = std::chrono::system_clock::now();
    if (steady_tp <= steady_now) {
      deadline_ = sys_now;
      return;
    }
    const SysDur rem_sys = std::chrono::duration_cast<SysDur>(steady_tp - steady_now);
    // Pure integer overflow check (safe even when sys_now is pre-1970):
    // if sys_now >= epoch, guard against exceeding SysTp::max(); if sys_now < 0,
    // any non-negative SysDur added to sys_now stays <= SysTp::max().
    if (sys_now.time_since_epoch() >= SysDur::zero() && rem_sys >= SysTp::max() - sys_now) {
      deadline_ = SysTp::max();
    } else {
      deadline_ = sys_now + rem_sys;
    }
  }

  std::chrono::system_clock::time_point deadline() const { return deadline_; }

  // Per-call credentials (composed with any channel-level CallCredentials from
  // CompositeChannelCredentials). Set before the RPC starts.
  void set_credentials(const std::shared_ptr<CallCredentials>& creds) { creds_ = creds; }
  std::shared_ptr<CallCredentials> credentials() const { return creds_; }

  // Initial metadata sent with the call, added before the RPC starts. Keys
  // are lowercased and `-bin` values base64-encoded by the core on the way
  // to the wire (§5.1), so both are passed raw here.
  void AddMetadata(const std::string& key, const std::string& value) {
    send_initial_metadata_.emplace(key, value);
  }

  // Wait-for-ready (design §4.4): when true, the call queues through
  // TRANSIENT_FAILURE / backoff / reconnect (and a GOAWAY drain) instead of
  // failing fast with UNAVAILABLE; it still honors the deadline and
  // TryCancel(). Default false (fail-fast), matching upstream.
  void set_wait_for_ready(bool wait_for_ready) { wait_for_ready_ = wait_for_ready; }
  // Upstream (deprecated): fail_fast == !wait_for_ready.
  void set_fail_fast(bool fail_fast) { set_wait_for_ready(!fail_fast); }

  // Upstream compression knobs: stored and ignored (egrpc never compresses;
  // compression is out of scope, design §5.1).
  void set_compression_algorithm(grpc_compression_algorithm algorithm) {
    compression_algorithm_ = algorithm;
  }
  grpc_compression_algorithm compression_algorithm() const { return compression_algorithm_; }
  // Upstream: delays sending initial metadata until the first message. egrpc
  // always sends HEADERS and the single request message together; a no-op.
  void set_initial_metadata_corked(bool /*corked*/) {}
  bool wait_for_ready() const { return wait_for_ready_; }

  // Overrides the :authority pseudo-header for this call only (default: the
  // channel's authority — GRPC_ARG_DEFAULT_AUTHORITY, else host:port). It
  // does not change TLS SNI or certificate verification. Set before the RPC
  // starts.
  void set_authority(const std::string& authority) { authority_ = authority; }

  // Requests cancellation of this RPC (design §5.6, §5.7). Thread-safe and
  // idempotent; legal before the call begins or concurrently from another
  // thread while the call is in flight. Copying the shared_ptr hook under
  // cancel_mu_ is allocation-free and noexcept.
  void TryCancel() {
    std::shared_ptr<std::function<void()>> fn;
    std::weak_ptr<void> weak_ch;
    std::weak_ptr<void> weak_comp;
    CancelTrampoline trampoline = nullptr;
    {
      std::lock_guard<std::mutex> lock(cancel_mu_);
      if (cancel_requested_) return;
      cancel_requested_ = true;
      fn = cancel_fn_;
      weak_ch = cancel_ch_;
      weak_comp = cancel_comp_;
      trampoline = cancel_trampoline_;
    }
    if (trampoline != nullptr) {
      if (auto comp = weak_comp.lock()) {
        trampoline(weak_ch.lock(), comp);
      }
    } else if (fn && *fn) {
      (*fn)();
    }
  }

  // Server metadata: initial metadata is valid after WaitForInitialMetadata(),
  // the first Read(), or Finish() / unary return; trailing metadata is valid
  // after Finish() / unary return. `-bin` values are base64-decoded. The
  // string_refs point into storage owned by this context and stay valid for
  // its lifetime.
  const std::multimap<grpc::string_ref, grpc::string_ref>& GetServerInitialMetadata() const {
    return recv_initial_view_;
  }
  const std::multimap<grpc::string_ref, grpc::string_ref>& GetServerTrailingMetadata() const {
    return recv_trailing_view_;
  }

  // Upstream: the peer address of the call, e.g. "ipv4:127.0.0.1:443" or
  // "ipv6:%5B::1%5D:443": the connection the call was submitted on, else the
  // channel target ("host:port") if it never reached one. Published when the
  // call completes (unary return / ClientReader::Finish()); empty before
  // then and for lame channels. Thread-safe.
  std::string peer() const {
    std::lock_guard<std::mutex> lock(peer_mu_);
    return peer_ ? *peer_ : std::string();
  }

  // Upstream: core's debug string for a failed call. egrpc has no such
  // string; always empty (the Status message carries the details).
  std::string debug_error_string() const { return std::string(); }

  // --- egrpc internal (M6/M7) ----------------------------------------------
  // True when the completed call's terminal status originated locally
  // (TryCancel, local deadline, transport teardown, shutdown) rather than
  // from the server (trailers grpc-status, HTTP status, server RST_STREAM).
  bool egrpc_status_is_local() const { return egrpc_status_is_local_; }
  // egrpc extension: true once valid gRPC initial metadata (:status 200,
  // application/grpc content-type) was received for this call.
  bool egrpc_initial_metadata_received() const { return egrpc_initial_metadata_received_; }

 private:
  // grpc::Channel and ClientStreamRawImpl are the shim's call drivers: they
  // consume the send side, bind TryCancel, and deposit received metadata.
  friend class grpc::Channel;
  friend class grpc::internal::ClientStreamRawImpl;
  friend class grpc::internal::ClientContextAccess;

  bool IsCancelRequested() const {
    std::lock_guard<std::mutex> lock(cancel_mu_);
    return cancel_requested_;
  }

  using CancelTrampoline = void (*)(const std::shared_ptr<void>&,
                                    const std::shared_ptr<void>&) noexcept;

  // Allocation-free cancel binding used on the hot RPC path. Returns true if
  // TryCancel() was already invoked on this context before the call started.
  bool BindCancelWeak(std::weak_ptr<void> ch, std::weak_ptr<void> comp,
                      CancelTrampoline trampoline) noexcept {
    std::lock_guard<std::mutex> lock(cancel_mu_);
    if (cancel_requested_) return true;
    cancel_ch_ = std::move(ch);
    cancel_comp_ = std::move(comp);
    cancel_trampoline_ = trampoline;
    cancel_fn_.reset();
    return false;
  }

  // Binds a cancel action for an in-flight call. Returns true if TryCancel()
  // was already invoked on this context before the call started.
  bool BindCancel(std::function<void()> fn) {
    auto shared_fn = std::make_shared<std::function<void()>>(std::move(fn));
    std::lock_guard<std::mutex> lock(cancel_mu_);
    if (cancel_requested_) return true;
    cancel_fn_ = std::move(shared_fn);
    cancel_trampoline_ = nullptr;
    cancel_ch_.reset();
    cancel_comp_.reset();
    return false;
  }

  void SetPeer(std::shared_ptr<const std::string> peer) noexcept {
    std::lock_guard<std::mutex> lock(peer_mu_);
    peer_ = std::move(peer);
  }

  void UnbindCancel() {
    std::lock_guard<std::mutex> lock(cancel_mu_);
    cancel_fn_.reset();
    cancel_trampoline_ = nullptr;
    cancel_ch_.reset();
    cancel_comp_.reset();
  }

  std::chrono::system_clock::time_point deadline_ = std::chrono::system_clock::time_point::max();
  std::optional<std::chrono::steady_clock::time_point> steady_deadline_;
  std::shared_ptr<CallCredentials> creds_;
  bool wait_for_ready_ = false;
  bool egrpc_status_is_local_ = false;
  bool egrpc_initial_metadata_received_ = false;
  std::multimap<std::string, std::string> send_initial_metadata_;
  std::string authority_;  // empty = channel default
  // Set by the call driver on completion (SetPeer); read by peer() from any
  // thread. Shared immutable string avoids per-RPC allocations.
  mutable std::mutex peer_mu_;
  std::shared_ptr<const std::string> peer_;
  grpc_compression_algorithm compression_algorithm_ = GRPC_COMPRESS_NONE;

  // Received metadata storage + views into it. multimap nodes are stable,
  // so the views never dangle.
  std::multimap<std::string, std::string> recv_initial_metadata_;
  std::multimap<std::string, std::string> recv_trailing_metadata_;
  std::multimap<grpc::string_ref, grpc::string_ref> recv_initial_view_;
  std::multimap<grpc::string_ref, grpc::string_ref> recv_trailing_view_;

  // Leaf lock guarding TryCancel() across caller threads (§5.7). Never held
  // while invoking *cancel_fn_ or cancel_trampoline_.
  mutable std::mutex cancel_mu_;
  bool cancel_requested_ = false;
  std::shared_ptr<std::function<void()>> cancel_fn_;
  std::weak_ptr<void> cancel_ch_;
  std::weak_ptr<void> cancel_comp_;
  CancelTrampoline cancel_trampoline_ = nullptr;
};

namespace internal {

// Lets the shim's header templates (which serialize/deserialize messages
// before/after the byte-level call) flag their locally-generated failures.
class ClientContextAccess {
 public:
  static void MarkStatusLocal(ClientContext* context) {
    if (context != nullptr) context->egrpc_status_is_local_ = true;
  }
  static void MarkInitialMetadataReceived(ClientContext* context) {
    if (context != nullptr) context->egrpc_initial_metadata_received_ = true;
  }
  // Test seam: binds a TryCancel() hook so fake readers can observe
  // cancellation. Returns true if TryCancel() was already requested.
  static bool BindCancel(ClientContext* context, std::function<void()> fn) {
    return context != nullptr && context->BindCancel(std::move(fn));
  }
  static bool IsCancelRequested(const ClientContext* context) {
    return context != nullptr && context->IsCancelRequested();
  }
};

}  // namespace internal
}  // namespace grpc
