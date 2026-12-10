// egrpc — channel over one EventThread-owned transport (design §4.1, §4.2,
// §4.4, §5.2–§5.7): connectivity FSM with backoff reconnect, non-blocking
// DNS, wait-for-ready admission, keepalive enforcement, GOAWAY drain &
// replace, and bounded clean shutdown.
#include "core/channel_impl.h"

#include <arpa/inet.h>
#include <egrpc/log.h>
#include <netinet/in.h>
#include <poll.h>

#include <algorithm>
#include <climits>
#include <cstring>
#include <string>
#include <utility>

namespace egrpc {
namespace internal {

namespace {

using std::chrono::milliseconds;
using std::chrono::steady_clock;

constexpr size_t kMaxHttp2Window = static_cast<size_t>(INT32_MAX);

// Upper bound for ENHANCE_YOUR_CALM keepalive_time doubling (§5.2).
constexpr milliseconds kMaxKeepaliveTime{24LL * 60 * 60 * 1000};

constexpr char kShutDownMessage[] = "channel is shut down";

// Clamps max_receive_message_size so that max_receive_message_size + 5 always
// fits within RFC 7540's INT32_MAX window limit (preserving the §5.4 invariant
// stream_window >= max_receive_message_size + 5 even if the caller asks for
// INT_MAX).
size_t ClampMaxReceiveMessageSize(size_t requested) {
  return std::min(requested, kMaxHttp2Window - 5);
}

// §5.4: stream_window = effective_max_receive_message_size + 5 B frame prefix
// + slack, clamped to INT32_MAX.
uint32_t ComputeStreamWindow(size_t effective_max_receive_message_size, size_t slack) {
  const size_t base = effective_max_receive_message_size + 5;
  if (slack >= kMaxHttp2Window - base) return static_cast<uint32_t>(kMaxHttp2Window);
  return static_cast<uint32_t>(base + slack);
}

BackoffOptions MakeBackoffOptions(const ChannelOptions& o) {
  BackoffOptions b;
  b.initial_backoff = o.initial_reconnect_backoff;
  b.multiplier = o.reconnect_backoff_multiplier;
  b.max_backoff = o.max_reconnect_backoff;
  b.jitter = o.reconnect_backoff_jitter;
  b.connect_timeout = o.connect_timeout;
  b.ready_stability_threshold = o.ready_stability_threshold;
  return b;
}

// Doubles keepalive_time, clamped to kMaxKeepaliveTime without overflow. A
// value already above the cap is left unchanged (never shortened).
milliseconds DoubleKeepaliveTime(milliseconds t) {
  if (t.count() <= 0 || t >= kMaxKeepaliveTime) return t;
  if (t >= kMaxKeepaliveTime / 2) return kMaxKeepaliveTime;
  return t * 2;
}

// Remaining whole milliseconds until `deadline` (0 if already passed).
// now + d, saturating at time_point::max() instead of overflowing.
steady_clock::time_point SaturatingDeadline(steady_clock::time_point now, milliseconds d) {
  if (d <= milliseconds(0)) return now;
  const auto headroom = steady_clock::time_point::max() - now;
  if (std::chrono::duration_cast<milliseconds>(headroom) <= d) {
    return steady_clock::time_point::max();
  }
  return now + d;
}

int RemainingMs(steady_clock::time_point deadline) {
  const auto now = steady_clock::now();
  if (deadline <= now) return 0;
  const auto ms = std::chrono::duration_cast<milliseconds>(deadline - now).count();
  return static_cast<int>(std::min<int64_t>(ms, INT_MAX));
}

// Family, address, and port only (ignores sin6_flowinfo / scope id).
bool SameEndpoint(const ResolvedAddress& a, const ResolvedAddress& b) {
  if (a.addr.ss_family != b.addr.ss_family) return false;
  if (a.addr.ss_family == AF_INET) {
    const auto* x = reinterpret_cast<const sockaddr_in*>(&a.addr);
    const auto* y = reinterpret_cast<const sockaddr_in*>(&b.addr);
    return x->sin_port == y->sin_port && x->sin_addr.s_addr == y->sin_addr.s_addr;
  }
  if (a.addr.ss_family == AF_INET6) {
    const auto* x = reinterpret_cast<const sockaddr_in6*>(&a.addr);
    const auto* y = reinterpret_cast<const sockaddr_in6*>(&b.addr);
    return x->sin6_port == y->sin6_port &&
           std::memcmp(&x->sin6_addr, &y->sin6_addr, sizeof(x->sin6_addr)) == 0;
  }
  return false;
}

// Upstream's peer string format: "ipv4:1.2.3.4:443" / "ipv6:%5B::1%5D:443".
std::string FormatPeerAddress(const ResolvedAddress& ra) {
  char buf[INET6_ADDRSTRLEN];
  if (ra.addr.ss_family == AF_INET) {
    const auto* a = reinterpret_cast<const sockaddr_in*>(&ra.addr);
    if (inet_ntop(AF_INET, &a->sin_addr, buf, sizeof(buf)) == nullptr) return {};
    return std::string("ipv4:") + buf + ":" + std::to_string(ntohs(a->sin_port));
  }
  if (ra.addr.ss_family == AF_INET6) {
    const auto* a = reinterpret_cast<const sockaddr_in6*>(&ra.addr);
    const uint16_t port = ntohs(a->sin6_port);
    if (IN6_IS_ADDR_V4MAPPED(&a->sin6_addr)) {
      // Upstream reports an IPv4-mapped address as ipv4.
      if (inet_ntop(AF_INET, &a->sin6_addr.s6_addr[12], buf, sizeof(buf)) == nullptr) return {};
      return std::string("ipv4:") + buf + ":" + std::to_string(port);
    }
    if (inet_ntop(AF_INET6, &a->sin6_addr, buf, sizeof(buf)) == nullptr) return {};
    // Upstream builds a URI whose path percent-encodes the brackets and the
    // '%' of a nonzero scope id.
    std::string host = buf;
    if (a->sin6_scope_id != 0) host += "%25" + std::to_string(a->sin6_scope_id);
    return "ipv6:%5B" + host + "%5D:" + std::to_string(port);
  }
  return {};
}

void UpdateMax(std::atomic<size_t>& high_water, size_t value) {
  if (value > high_water.load(std::memory_order_relaxed)) {
    high_water.store(value, std::memory_order_relaxed);
  }
}

void CloseCompletionLocal(const std::shared_ptr<CallCompletion>& completion, StatusCode code,
                          std::string message) {
  CallCompletion::Result r;
  r.code = code;
  r.message = std::move(message);
  r.origin = StatusOrigin::kLocal;
  completion->Close(std::move(r), /*discard_queued=*/true);
}

}  // namespace

ChannelImpl::ChannelImpl(std::string host, uint16_t port, TlsConfig tls, ChannelOptions options)
    : host_(std::move(host)),
      port_(port),
      // IPv6 literals must be re-bracketed in :authority (§5.1); host_ itself
      // stays bare for the resolver and SNI.
      authority_(!options.default_authority.empty()
                     ? options.default_authority
                     : (host_.find(':') == std::string::npos ? host_ : "[" + host_ + "]") + ":" +
                           std::to_string(port)),
      user_agent_(FormatUserAgent(options.user_agent_prefix)),
      target_(std::make_shared<const std::string>(
          (host_.find(':') == std::string::npos ? host_ : "[" + host_ + "]") + ":" +
          std::to_string(port))),
      tls_(std::move(tls)),
      options_(std::move(options)),
      effective_max_receive_message_size_(
          ClampMaxReceiveMessageSize(options_.max_receive_message_size)),
      stream_window_(
          ComputeStreamWindow(effective_max_receive_message_size_, options_.stream_window_slack)),
      effective_max_queued_bytes_(options_.max_queued_bytes == 0 ? stream_window_
                                                                 : options_.max_queued_bytes),
      loop_(EventThread::Options{options_.event_thread_stack_size}),
      backoff_(MakeBackoffOptions(options_)),
      resolver_(options_.resolve_fn),
      effective_keepalive_time_(options_.http2.keepalive_time) {
  effective_keepalive_time_ms_.store(effective_keepalive_time_.count(), std::memory_order_relaxed);
  active_calls_.reserve(std::min<uint32_t>(options_.http2.max_concurrent_streams, 64));
  loop_.SetWakeupCallback([this] { DrainWakeupQueues(); });
  loop_.SetPostOpsCallback([this] { FlushAfterOps(); });
  loop_.SetFatalExitCallback([this] {
    ClearCancelQueue();
    CloseIncomingQueues("event loop poll() error");
    FatalLoopExit("event loop poll() error");
  });
  loop_ok_ = loop_.Start();
  if (!loop_ok_) {
    // No thread running: safe to write EventThread-owned state from here.
    SetState(ConnectivityState::kShutdown);
    last_failure_detail_ = "failed to start channel event thread";
    terminal_error_ = last_failure_detail_;
  }
}

ChannelImpl::~ChannelImpl() { Shutdown(); }

ChannelImpl::CallHandle ChannelImpl::StartCall(
    CallMode mode, const std::string& method_path, std::string request,
    Http2Session::HeaderList metadata,
    std::optional<std::chrono::steady_clock::time_point> deadline, uint64_t preallocated_id,
    std::shared_ptr<CallCompletion> prebound_completion, bool wait_for_ready,
    std::string authority_override, bool already_framed) {
  const uint64_t call_id = preallocated_id != 0 ? preallocated_id : AllocateCallId();
  std::shared_ptr<CallCompletion> completion = prebound_completion
                                                   ? std::move(prebound_completion)
                                                   : std::make_shared<CallCompletion>(call_id);
  if (completion->call_id() == 0) completion->set_call_id(call_id);
  completion->SetPeerShared(target_);

  // Send-path bound (§4.5) and 32-bit gRPC length-prefix wire limit (§5.1):
  // checked before anything is queued, so the caller gets kResourceExhausted
  // without a wire exchange, like upstream.
  const size_t payload_size =
      already_framed ? (request.size() >= 5 ? request.size() - 5 : 0) : request.size();
  const size_t effective_max_send =
      std::min<size_t>(options_.max_send_message_size, std::numeric_limits<uint32_t>::max());
  if (payload_size > effective_max_send) {
    CloseCompletionLocal(completion, StatusCode::kResourceExhausted,
                         "Sent message larger than max (" + std::to_string(payload_size) + " vs. " +
                             std::to_string(effective_max_send) + ")");
    return {call_id, std::move(completion)};
  }

  // Illegal metadata would be rejected by nghttp2 at submit time and surface
  // as a retryable UNAVAILABLE; fail it locally and permanently instead.
  {
    std::string metadata_error;
    if (!ValidateOutgoingMetadata(metadata, &metadata_error)) {
      CloseCompletionLocal(completion, StatusCode::kInternal, std::move(metadata_error));
      return {call_id, std::move(completion)};
    }
  }

  for (char c : authority_override) {
    const auto u = static_cast<unsigned char>(c);
    if (u < 0x20 || u == 0x7F) {
      CloseCompletionLocal(completion, StatusCode::kInternal,
                           "call authority must not contain ASCII control characters");
      return {call_id, std::move(completion)};
    }
  }

  // Pre-submission TryCancel (§5.7): fail immediately without touching the wire.
  if (completion->cancel_requested()) {
    CloseCompletionLocal(completion, StatusCode::kCancelled, "Cancelled");
    return {call_id, std::move(completion)};
  }

  auto fail_unavailable = [&] {
    std::string detail;
    {
      std::lock_guard<std::mutex> lock(terminal_error_mu_);
      detail = terminal_error_;
    }
    CloseCompletionLocal(completion, StatusCode::kUnavailable,
                         detail.empty() ? kShutDownMessage : std::move(detail));
  };

  // §5.7: once Shutdown() has begun, refuse without posting (and so without
  // ever starting a connect or DNS resolve).
  if (!loop_ok_ || shutting_down_.load(std::memory_order_acquire)) {
    fail_unavailable();
    return {call_id, std::move(completion)};
  }

  PendingCall pc;
  pc.call_id = call_id;
  pc.mode = mode;
  pc.completion = completion;
  pc.method_path = method_path;
  if (already_framed) {
    pc.framed_body = std::move(request);
  } else {
    pc.framed_body.reserve(5 + request.size());
    AppendGrpcFramePrefix(request.size(), &pc.framed_body);
    pc.framed_body += request;
  }
  pc.metadata = std::move(metadata);
  pc.deadline = deadline;
  pc.wait_for_ready = wait_for_ready;
  pc.authority = std::move(authority_override);

  bool admitted = false;
  {
    std::lock_guard<std::mutex> lock(incoming_mu_);
    if (!incoming_closed_) {
      incoming_calls_.push_back(std::move(pc));
      admitted = true;
    }
  }
  if (!admitted) {
    fail_unavailable();
  } else {
    loop_.Wake();
  }
  return {call_id, std::move(completion)};
}

CallCompletion::Result ChannelImpl::UnaryCall(
    const std::string& method_path, std::string request, Http2Session::HeaderList metadata,
    std::optional<std::chrono::steady_clock::time_point> deadline, bool wait_for_ready) {
  CallHandle handle = StartCall(CallMode::kUnary, method_path, std::move(request),
                                std::move(metadata), deadline, /*preallocated_id=*/0,
                                /*prebound_completion=*/nullptr, wait_for_ready);
  return handle.completion->Wait();
}

void ChannelImpl::CancelCall(uint64_t call_id) {
  if (!loop_ok_ || call_id == 0) return;
  loop_.Post([this, call_id] { HandleCancelCall(call_id); });
}

void ChannelImpl::CancelCall(const std::shared_ptr<CallCompletion>& completion) noexcept {
  if (!completion) return;
  completion->RequestCancel();
  if (!loop_ok_) return;
  {
    std::lock_guard<std::mutex> lock(cancel_mu_);
    if (cancel_closed_) return;
    if (!completion->cancel_enqueued_) {
      completion->cancel_enqueued_ = true;
      completion->next_cancel_ = std::move(cancel_head_);
      cancel_head_ = completion;
    }
  }
  loop_.Wake();
}

void ChannelImpl::DrainCancelQueue() {
  std::shared_ptr<CallCompletion> head;
  {
    std::lock_guard<std::mutex> lock(cancel_mu_);
    head = std::move(cancel_head_);
  }
  while (head) {
    auto next = std::move(head->next_cancel_);
    const uint64_t cid = head->call_id();
    head.reset();
    if (cid != 0) HandleCancelCall(cid);
    head = std::move(next);
  }
}

void ChannelImpl::ClearCancelQueue() {
  std::shared_ptr<CallCompletion> head;
  {
    std::lock_guard<std::mutex> lock(cancel_mu_);
    cancel_closed_ = true;
    head = std::move(cancel_head_);
  }
  while (head) {
    auto next = std::move(head->next_cancel_);
    head.reset();
    head = std::move(next);
  }
}

void ChannelImpl::DrainWakeupQueues() {
  DrainCancelQueue();
  DrainIncomingQueues();
  FlushAfterOps();
}

void ChannelImpl::DrainIncomingQueues() {
  drain_incoming_calls_.clear();
  drain_incoming_reads_.clear();
  {
    std::lock_guard<std::mutex> lock(incoming_mu_);
    drain_incoming_calls_.swap(incoming_calls_);
    drain_incoming_reads_.swap(incoming_reads_);
  }
  for (auto& op : drain_incoming_reads_) {
    HandleReadConsumed(op.call_id, op.wire_bytes);
  }
  drain_incoming_reads_.clear();
  for (auto& pc : drain_incoming_calls_) {
    HandleNewCall(std::move(pc));
  }
  drain_incoming_calls_.clear();
}

void ChannelImpl::CloseIncomingQueues(const char* fail_message) {
  std::vector<PendingCall> remaining;
  {
    std::lock_guard<std::mutex> lock(incoming_mu_);
    incoming_closed_ = true;
    remaining.swap(incoming_calls_);
    incoming_reads_.clear();
  }
  for (auto& pc : remaining) {
    if (pc.completion->cancel_requested()) {
      CloseCompletionLocal(pc.completion, StatusCode::kCancelled, "Cancelled");
    } else {
      CloseCompletionLocal(pc.completion, StatusCode::kUnavailable, fail_message);
    }
  }
}

void ChannelImpl::NotifyReadConsumed(uint64_t call_id, size_t wire_bytes) {
  if (!loop_ok_ || call_id == 0) return;
  bool queued = false;
  {
    std::lock_guard<std::mutex> lock(incoming_mu_);
    if (!incoming_closed_) {
      incoming_reads_.push_back(ReadConsumedOp{call_id, wire_bytes});
      queued = true;
    }
  }
  if (queued) loop_.Wake();
}

void ChannelImpl::Shutdown() {
  std::lock_guard<std::mutex> lock(shutdown_mu_);
  if (shutdown_done_) return;
  shutdown_done_ = true;

  // The total budget starts now, not when DoShutdown() finally runs.
  const auto deadline = SaturatingDeadline(steady_clock::now(), options_.shutdown_timeout);
  shutdown_deadline_ns_.store(static_cast<int64_t>(deadline.time_since_epoch().count()),
                              std::memory_order_release);

  // Close the admission gate first: StartCall and any HandleNewCall still
  // queued ahead of DoShutdown() reject without starting a connect.
  shutting_down_.store(true, std::memory_order_release);

  if (!loop_ok_) return;  // loop never ran; nothing to drain or join

  // Atomically closes the EventThread Post() gate and appends DoShutdown() as
  // the last op before thread exit, preventing any call from slipping in after
  // DoShutdown() and avoiding deadlock if poll() exited early.
  loop_.Stop([this] { DoShutdown(); });
  // The EventThread has joined; drop any cancellation or call queued after its
  // final drain (also covers a fatal poll() exit that skipped DoShutdown()).
  ClearCancelQueue();
  CloseIncomingQueues(kShutDownMessage);
}

// --- Event-thread only -------------------------------------------------------

void ChannelImpl::SetState(ConnectivityState state) {
  state_ = state;
  if (state == ConnectivityState::kTransientFailure) sticky_tf_ = true;
  if (state == ConnectivityState::kReady || state == ConnectivityState::kIdle ||
      state == ConnectivityState::kShutdown) {
    sticky_tf_ = false;
  }
  // gRFC A62 sticky TRANSIENT_FAILURE: retries after a failed attempt are
  // still reported (and admitted) as TRANSIENT_FAILURE until one succeeds.
  const ConnectivityState published = (state == ConnectivityState::kConnecting && sticky_tf_)
                                          ? ConnectivityState::kTransientFailure
                                          : state;
  {
    std::lock_guard<std::mutex> lock(state_mu_);
    if (state_snapshot_.load(std::memory_order_relaxed) == published) return;
    state_snapshot_.store(published, std::memory_order_release);
  }
  state_cv_.notify_all();
}

void ChannelImpl::RequestConnect() {
  if (!loop_ok_ || shutting_down_.load(std::memory_order_acquire)) return;
  loop_.Post([this] {
    if (state_ == ConnectivityState::kIdle) StartConnecting();
  });
}

void ChannelImpl::ResetConnectionBackoff() {
  if (!loop_ok_ || shutting_down_.load(std::memory_order_acquire)) return;
  loop_.Post([this] {
    backoff_.ResetAttempts();
    if (state_ == ConnectivityState::kTransientFailure && reconnect_timer_ != 0) {
      StartConnecting();  // cancels reconnect_timer_
    }
  });
}

bool ChannelImpl::WaitForStateChange(ConnectivityState last,
                                     std::chrono::steady_clock::time_point deadline) {
  std::unique_lock<std::mutex> lock(state_mu_);
  return state_cv_.wait_until(
      lock, deadline, [&] { return state_snapshot_.load(std::memory_order_acquire) != last; });
}

void ChannelImpl::HandleNewCall(PendingCall pc) {
  if (shutting_down_.load(std::memory_order_acquire) || state_ == ConnectivityState::kShutdown) {
    CloseCompletionLocal(pc.completion, StatusCode::kUnavailable, kShutDownMessage);
    return;
  }
  if (pc.completion->cancel_requested()) {
    CloseCompletionLocal(pc.completion, StatusCode::kCancelled, "Cancelled");
    return;
  }
  const auto now = steady_clock::now();
  if (pc.deadline.has_value() && *pc.deadline <= now) {
    CloseCompletionLocal(pc.completion, StatusCode::kDeadlineExceeded, "Deadline Exceeded");
    return;
  }
  // §4.4 admission table (gRFC A62): fail-fast calls fail immediately only
  // in TRANSIENT_FAILURE. While a READY connection drains after GOAWAY they
  // queue for its replacement, like wait-for-ready calls.
  if (!pc.wait_for_ready && (state_ == ConnectivityState::kTransientFailure ||
                             (state_ == ConnectivityState::kConnecting && sticky_tf_))) {
    CloseCompletionLocal(pc.completion, StatusCode::kUnavailable, last_failure_detail_);
    return;
  }

  // Local deadline timer (§5.6): armed at admission so even calls queued in
  // pending_calls_ (connecting, backoff, or at the concurrent-stream cap)
  // fail on time.
  if (pc.deadline.has_value()) {
    const uint64_t cid = pc.call_id;
    pc.deadline_timer = loop_.AddTimer(*pc.deadline - now, [this, cid] { OnCallDeadline(cid); });
  }

  switch (state_) {
    case ConnectivityState::kIdle:
      pending_calls_.push_back(std::move(pc));
      StartConnecting();
      return;
    case ConnectivityState::kConnecting:
    case ConnectivityState::kTransientFailure:
      pending_calls_.push_back(std::move(pc));
      return;
    case ConnectivityState::kReady:
      // FIFO behind any already-queued calls; submits immediately when below
      // the concurrent-stream cap and not draining after GOAWAY. Outbound
      // frames are flushed once at the end of the RunPendingOps() batch so
      // concurrent callers coalesce into one TLS record / write() syscall.
      pending_calls_.push_back(std::move(pc));
      PumpPendingCalls();
      needs_flush_ = true;
      needs_rearm_keepalive_ = true;
      return;
    case ConnectivityState::kShutdown:
      FailPendingCall(pc, StatusCode::kUnavailable, kShutDownMessage);
      return;
  }
}

void ChannelImpl::HandleCancelCall(uint64_t call_id) {
  TerminateCallById(call_id, StatusCode::kCancelled, "Cancelled", /*timer_already_fired=*/false);
}

void ChannelImpl::OnCallDeadline(uint64_t call_id) {
  TerminateCallById(call_id, StatusCode::kDeadlineExceeded, "Deadline Exceeded",
                    /*timer_already_fired=*/true);
}

std::unique_ptr<CallState> ChannelImpl::ExtractActiveCall(uint64_t call_id) {
  for (size_t i = 0; i < active_calls_.size(); ++i) {
    if (active_calls_[i]->call_id() == call_id) {
      std::unique_ptr<CallState> call = std::move(active_calls_[i]);
      if (i + 1 < active_calls_.size()) {
        active_calls_[i] = std::move(active_calls_.back());
      }
      active_calls_.pop_back();
      return call;
    }
  }
  return nullptr;
}

CallState* ChannelImpl::FindActiveCall(uint64_t call_id) {
  for (const auto& c : active_calls_) {
    if (c->call_id() == call_id) return c.get();
  }
  return nullptr;
}

void ChannelImpl::TerminateCallById(uint64_t call_id, StatusCode code, const char* message,
                                    bool timer_already_fired) {
  for (auto it = pending_calls_.begin(); it != pending_calls_.end(); ++it) {
    if (it->call_id == call_id) {
      if (!timer_already_fired && it->deadline_timer != 0) {
        loop_.CancelTimer(it->deadline_timer);
      }
      auto completion = std::move(it->completion);
      pending_calls_.erase(it);
      last_call_activity_ = steady_clock::now();
      CloseCompletionLocal(completion, code, message);
      return;
    }
  }

  if (std::unique_ptr<CallState> call = ExtractActiveCall(call_id)) {
    last_call_activity_ = steady_clock::now();
    if (!timer_already_fired && call->deadline_timer() != 0) {
      loop_.CancelTimer(call->deadline_timer());
    }
    const int32_t sid = call->stream_id();
    // Detach stream callbacks before tearing down CallState, and queue/flush
    // RST_STREAM before waking the caller in FailLocal() so the reset is
    // already dispatched by the time Finish()/UnaryCall() returns.
    if (HasLiveSession() && sid > 0) {
      h2_->DetachStream(sid);
      h2_->ResetStream(sid, Http2Session::kHttp2Cancel);
      FlushOutput();
    }
    call->FailLocal(code, message);
    // A freed slot admits queued calls; a GOAWAY-draining session whose last
    // stream just ended is replaced.
    if (HasLiveSession()) {
      PumpPendingCalls();
      if (HasLiveSession()) FlushOutput();
    }
    RearmKeepalive();
    return;
  }

  auto draining_it = draining_calls_.find(call_id);
  if (draining_it != draining_calls_.end()) {
    std::unique_ptr<CallState> call = std::move(draining_it->second);
    draining_calls_.erase(draining_it);
    if (!timer_already_fired && call->deadline_timer() != 0) {
      loop_.CancelTimer(call->deadline_timer());
    }
    // The wire RPC already finished on the server; discard unread local
    // messages and finalize with the server's already-received status so early
    // Finish()/TryCancel() is consistent regardless of message count.
    call->FinalizeDiscarding();
  }
}

void ChannelImpl::HandleReadConsumed(uint64_t call_id, size_t wire_bytes) {
  if (CallState* call = FindActiveCall(call_id)) {
    call->DrainScannerToQueue();
    if (HasLiveSession() && call->stream_id() > 0 && wire_bytes > 0) {
      h2_->ConsumeStream(call->stream_id(), wire_bytes);
      needs_flush_ = true;
    }
    return;
  }

  auto draining_it = draining_calls_.find(call_id);
  if (draining_it != draining_calls_.end()) {
    CallState* call = draining_it->second.get();
    call->DrainScannerToQueue();
    if (call->is_closed()) {
      if (call->deadline_timer() != 0) loop_.CancelTimer(call->deadline_timer());
      draining_calls_.erase(draining_it);
    }
  }
}

size_t ChannelImpl::MaxConcurrentCalls() const {
  const uint32_t local = options_.http2.max_concurrent_streams;
  if (h2_ == nullptr) return local;
  // Wait for the server's initial SETTINGS before admitting streams so we
  // honor a peer's low SETTINGS_MAX_CONCURRENT_STREAMS from the very first RPC.
  if (!h2_->remote_settings_received()) return 0;
  return std::min(local, h2_->remote_max_concurrent_streams());
}

void ChannelImpl::PumpPendingCalls() {
  if (state_ != ConnectivityState::kReady || h2_ == nullptr) return;
  if (goaway_received_) {
    // §4.2: never open streams on a draining connection. Once its last
    // stream has finished, replace it (queued wait-for-ready calls go to the
    // replacement connection).
    if (active_calls_.empty()) EnterTransientFailure(goaway_detail_);
    return;
  }
  bool submitted = false;
  while (state_ == ConnectivityState::kReady && h2_ != nullptr && !pending_calls_.empty() &&
         active_calls_.size() < MaxConcurrentCalls()) {
    PendingCall pc = std::move(pending_calls_.front());
    pending_calls_.pop_front();
    SubmitCall(std::move(pc));
    submitted = true;
  }
  // 0 → 1 active streams re-enables keepalive when permit_without_calls=false.
  if (submitted) RearmKeepalive();
}

void ChannelImpl::SchedulePumpPendingCalls() {
  // While OnSocketReady() is still draining inbound frames, it is guaranteed
  // to run PumpPendingCalls() + FlushOutput() right after DrainSocket()
  // unwinds, so avoid scheduling an extra poll(0) turn per completed RPC.
  // Once OnSocketReady() moves past DrainSocket() into FlushOutput(),
  // will_pump_pending_ is false so stream closes triggered during FlushOutput()
  // (e.g. nghttp2 sending RST_STREAM(PROTOCOL_ERROR)) still schedule a pump.
  if (will_pump_pending_ || pump_scheduled_ || !HasLiveSession()) return;
  pump_scheduled_ = true;
  loop_.ScheduleNextTurn([this] {
    if (!pump_scheduled_) return;
    pump_scheduled_ = false;
    if (!HasLiveSession()) return;
    PumpPendingCalls();
    if (HasLiveSession()) FlushOutput();
    RearmKeepalive();
  });
}

void ChannelImpl::StartConnecting() {
  if (state_ == ConnectivityState::kShutdown || shutting_down_.load(std::memory_order_acquire)) {
    return;
  }
  for (TimerId* t : {&reconnect_timer_, &connect_timer_, &address_timer_, &idle_timer_}) {
    if (*t != 0) {
      loop_.CancelTimer(*t);
      *t = 0;
    }
  }
  SetState(ConnectivityState::kConnecting);
  connect_attempts_.fetch_add(1, std::memory_order_relaxed);
  attempt_started_ = steady_clock::now();

  loop_.UnwatchFd();
  h2_.reset();
  sock_.reset();
  goaway_received_ = false;
  pending_goaway_process_ = false;
  goaway_too_many_pings_applied_ = false;
  goaway_last_stream_id_ = std::numeric_limits<int32_t>::max();
  connection_carried_call_ = false;
  connected_address_index_ = SIZE_MAX;
  read_yield_pending_ = false;
  write_yield_pending_ = false;
  pump_scheduled_ = false;
  needs_flush_ = false;
  needs_rearm_keepalive_ = false;
  default_authority_verified_ = false;
  tls_read_wants_write_ = false;
  tls_write_pending_ = false;
  tls_write_wants_read_ = false;

  // §5.3: every attempt gets max(connect_timeout, current_backoff). Covers
  // DNS, TCP, TLS, and the peer's initial SETTINGS.
  const milliseconds attempt_timeout = backoff_.CurrentConnectTimeout();
  attempt_deadline_ = SaturatingDeadline(attempt_started_, attempt_timeout);
  connect_timer_ = loop_.AddTimer(attempt_timeout, [this] {
    connect_timer_ = 0;
    if (state_ != ConnectivityState::kConnecting) return;
    if (resolving_dns_) {
      resolver_.Invalidate();
      resolving_dns_ = false;
      EnterTransientFailure("DNS resolution timeout");
    } else if (h2_ != nullptr) {
      EnterTransientFailure("timed out waiting for peer HTTP/2 SETTINGS");
    } else {
      EnterTransientFailure("connect timeout");
    }
  });

  // §4.1: re-resolve on every attempt, off the EventThread. on_ready runs on
  // the resolver thread; DoShutdown()/FatalLoopExit() shut the resolver down
  // (clearing on_ready under its slot mutex) before this EventThread exits,
  // and a Post() refused during shutdown is benign. On an immediate resolver
  // failure (worker cap / thread creation) on_ready runs synchronously here;
  // Post() from the EventThread is safe (no EventThread lock is held while
  // ops/timers run) and defers OnDnsResolved() to the next turn.
  resolving_dns_ = true;
  dns_gen_ = ++next_dns_gen_;
  resolver_.Resolve(host_, port_, dns_gen_,
                    [this](uint64_t gen) { loop_.Post([this, gen] { OnDnsResolved(gen); }); });
}

void ChannelImpl::OnDnsResolved(uint64_t generation) {
  (void)generation;  // the slot's own generation tag is authoritative
  if (state_ != ConnectivityState::kConnecting || !resolving_dns_) return;
  std::optional<ResolveResult> res = resolver_.TakeResult();
  // Absent or superseded result (e.g. a duplicate or late wakeup): keep
  // waiting for the current generation's own wakeup.
  if (!res.has_value() || res->generation != dns_gen_) return;
  resolving_dns_ = false;
  if (!res->ok()) {
    EnterTransientFailure(res->error.empty() ? "DNS resolution failed" : res->error);
    return;
  }
  attempt_addresses_.clear();
  for (const ResolvedAddress& ra : res->addresses) {
    if (ra.len == 0 || ra.len > sizeof(sockaddr_storage)) continue;
    attempt_addresses_.push_back(ra);
  }
  // Try the address that last connected first, so one unreachable address
  // family (e.g. broken IPv6) costs a per-address timeout once, not on
  // every reconnect.
  if (preferred_address_.has_value()) {
    for (size_t i = 1; i < attempt_addresses_.size(); ++i) {
      const ResolvedAddress& ra = attempt_addresses_[i];
      if (SameEndpoint(ra, *preferred_address_)) {
        std::rotate(attempt_addresses_.begin(), attempt_addresses_.begin() + i,
                    attempt_addresses_.begin() + i + 1);
        break;
      }
    }
  }
  if (!tls_ctx_) tls_ctx_ = std::make_unique<TlsClientContext>();
  sock_ = std::make_unique<TlsSocket>();
  if (!sock_->StartConnect(host_, attempt_addresses_, tls_, tls_ctx_.get())) {
    EnterTransientFailure(sock_->error().empty() ? "connect failed" : sock_->error());
    return;
  }
  WatchConnectingFd();
  ArmAddressTimer();
}

void ChannelImpl::WatchConnectingFd() {
  loop_.WatchFd(
      sock_->fd(), [this] { return sock_ != nullptr ? sock_->DesiredPollEvents() : short{0}; },
      [this](short) { OnConnectProgress(); });
}

void ChannelImpl::ArmAddressTimer() {
  if (address_timer_ != 0) {
    loop_.CancelTimer(address_timer_);
    address_timer_ = 0;
  }
  if (sock_ == nullptr) return;
  const size_t remaining = sock_->remaining_addresses();
  if (remaining == 0) return;  // the attempt's connect_timer_ bounds the last one
  // Split what is left of the attempt evenly over the current address and
  // the ones after it (a silently dropped SYN must not consume the whole
  // attempt), with a floor so a slow but working path still gets a chance.
  const auto now = steady_clock::now();
  const auto left = attempt_deadline_ > now
                        ? std::chrono::duration_cast<milliseconds>(attempt_deadline_ - now)
                        : milliseconds(0);
  const milliseconds slice =
      std::max(milliseconds(250), left / static_cast<int64_t>(remaining + 1));
  address_timer_ = loop_.AddTimer(slice, [this] {
    address_timer_ = 0;
    if (state_ != ConnectivityState::kConnecting || sock_ == nullptr || h2_ != nullptr) return;
    const size_t prev_remaining = sock_->remaining_addresses();
    const TlsSocket::IoStatus st = sock_->SkipToNextAddress("connect to address timed out");
    HandleConnectStatus(st, prev_remaining);
  });
}

void ChannelImpl::OnConnectProgress() {
  if (state_ != ConnectivityState::kConnecting || sock_ == nullptr || h2_ != nullptr) return;
  const size_t prev_remaining = sock_->remaining_addresses();
  HandleConnectStatus(sock_->ContinueConnect(), prev_remaining);
}

void ChannelImpl::HandleConnectStatus(TlsSocket::IoStatus st, size_t prev_remaining) {
  if (st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite) {
    // Address fallback: a failed or timed-out connect to one resolved address
    // opens a new socket for the next one (often reusing the fd number) —
    // watch it and restart its slice.
    if (sock_->remaining_addresses() != prev_remaining && sock_->fd() >= 0) {
      WatchConnectingFd();
      ArmAddressTimer();
    }
    return;
  }
  if (address_timer_ != 0) {
    loop_.CancelTimer(address_timer_);
    address_timer_ = 0;
  }
  if (st == TlsSocket::IoStatus::kOk) {
    const size_t index = sock_->address_count() - sock_->remaining_addresses() - 1;
    // Committed as preferred_address_ only once the peer's SETTINGS arrive.
    connected_address_index_ = index;
    // Keep connect_timer_ armed (and state CONNECTING) until the server's
    // initial HTTP/2 SETTINGS arrives, so a peer that completes TLS/ALPN but
    // never speaks HTTP/2 still times out.
    StartSession();
    return;
  }
  EnterTransientFailure(sock_->error().empty() ? "connect failed" : sock_->error());
}

void ChannelImpl::StartSession() {
  Http2Session::Hooks hooks;
  // Runs inside an nghttp2 callback: only record state and defer work.
  hooks.on_remote_settings = [this] {
    if (connect_timer_ != 0) {
      loop_.CancelTimer(connect_timer_);
      connect_timer_ = 0;
    }
    if (state_ == ConnectivityState::kConnecting) {
      // Peer first, so a thread woken by the READY transition sees it.
      peer_address_.reset();
      if (connected_address_index_ < attempt_addresses_.size()) {
        preferred_address_ = attempt_addresses_[connected_address_index_];
        std::string formatted = FormatPeerAddress(*preferred_address_);
        if (!formatted.empty()) {
          peer_address_ = std::make_shared<const std::string>(std::move(formatted));
        }
      }
      SetState(ConnectivityState::kReady);
      last_call_activity_ = steady_clock::now();
      ready_at_ = last_call_activity_;
      ArmIdleTimer();
      backoff_.OnReady(ready_at_);
    }
    SchedulePumpPendingCalls();
  };
  // GOAWAY (§4.2, §5.2): runs inside an nghttp2 callback — never destroy or
  // re-enter the session here; ProcessPendingGoaway() acts once it unwinds.
  hooks.on_goaway = [this](uint32_t error_code, int32_t last_stream_id, bool too_many_pings) {
    goaway_received_ = true;
    goaway_last_stream_id_ = std::min(goaway_last_stream_id_, last_stream_id);
    goaway_detail_ = "server sent GOAWAY (error_code=" + std::to_string(error_code) + ")";
    if (too_many_pings && !goaway_too_many_pings_applied_) {
      goaway_too_many_pings_applied_ = true;
      const milliseconds old_time = effective_keepalive_time_;
      effective_keepalive_time_ = DoubleKeepaliveTime(old_time);
      effective_keepalive_time_ms_.store(effective_keepalive_time_.count(),
                                         std::memory_order_relaxed);
      egrpc::Log(egrpc::LogLevel::kWarn, "keepalive",
                 "received GOAWAY(ENHANCE_YOUR_CALM/too_many_pings); doubling keepalive_time "
                 "from " +
                     std::to_string(old_time.count()) + " ms to " +
                     std::to_string(effective_keepalive_time_.count()) + " ms");
    }
    pending_goaway_process_ = true;
  };

  Http2SessionOptions h2_opts = options_.http2;
  // §5.4: derived stream window, never smaller than max_receive_message_size + 5.
  h2_opts.initial_window_size = stream_window_;
  // §5.2: carries any ENHANCE_YOUR_CALM doubling across reconnects.
  h2_opts.keepalive_time = effective_keepalive_time_;

  h2_ = std::make_unique<Http2Session>(h2_opts, std::move(hooks), steady_clock::now());
  if (!h2_->ok()) {
    EnterTransientFailure(h2_->error());
    return;
  }

  // Pre-verify the channel's default :authority against this connection's
  // verified peer certificate once per connection (avoids per-RPC string
  // parsing and SAN lookups on the common default-authority path).
  {
    const std::string default_host = AuthorityHost(authority_);
    const bool original_target = !options_.ssl_override_target_name.empty() &&
                                 authority_ == options_.ssl_override_target_name;
    default_authority_verified_ = WithoutRootDot(default_host) == sock_->tls_name() ||
                                  original_target || sock_->PeerMatchesHost(default_host);
  }

  loop_.WatchFd(
      sock_->fd(),
      [this] {
        // Honor OpenSSL's pending-operation contract: when an SSL_write_ex or
        // SSL_read_ex returned WANT_READ/WANT_WRITE, poll ONLY the readiness
        // needed to retry that exact operation so we never issue the opposite
        // SSL call first or busy-spin on an unserviced event. (POSIX poll
        // still delivers POLLERR/POLLHUP regardless of requested events.)
        // A write blocked on plain TCP backpressure (WANT_WRITE) keeps
        // reading: SSL_read_ex is independent of a pending SSL_write_ex, and
        // inbound PING acks, WINDOW_UPDATEs, trailers, and GOAWAY must still
        // be processed while the upload is stalled.
        // A read waiting on POLLOUT takes precedence: OnSocketReady() can
        // make no progress on POLLIN alone then, so polling it would spin.
        if (tls_read_wants_write_) {
          return static_cast<short>(POLLOUT);
        }
        if (tls_write_pending_) {
          return static_cast<short>(tls_write_wants_read_ ? POLLIN : (POLLIN | POLLOUT));
        }
        short events = POLLIN;
        if (h2_ != nullptr && h2_->WantWrite()) events |= POLLOUT;
        return events;
      },
      [this](short revents) { OnSocketReady(revents); });

  // Connection preface + SETTINGS. State stays CONNECTING until the server's
  // SETTINGS arrives (on_remote_settings); pending calls are pumped then.
  FlushOutput();
}

void ChannelImpl::OnSocketReady(short revents) {
  if (!HasLiveSession()) return;
  // Retry an interrupted OpenSSL write before issuing any SSL_read_ex.
  if (tls_write_pending_) {
    const bool write_ready =
        (revents & (POLLERR | POLLHUP)) != 0 ||
        (tls_write_wants_read_ ? (revents & POLLIN) != 0 : (revents & POLLOUT) != 0);
    if (write_ready) FlushOutput();
    if (!HasLiveSession()) return;
    if (tls_write_pending_ && tls_write_wants_read_) {
      RearmKeepalive();
      return;
    }
  }

  const bool want_read = tls_read_wants_write_ ? (revents & (POLLOUT | POLLERR | POLLHUP)) != 0
                                               : (revents & (POLLIN | POLLERR | POLLHUP)) != 0;
  {
    struct WillPumpGuard {
      bool& flag;
      explicit WillPumpGuard(bool& f) : flag(f) { flag = true; }
      ~WillPumpGuard() { flag = false; }
    } guard(will_pump_pending_);
    if (want_read) DrainSocket();
    // All Http2Session callbacks have unwound from here on.
    if (HasLiveSession()) ProcessPendingIgnoredConsumes();
    if (HasLiveSession()) ProcessPendingProtocolResets();
    if (HasLiveSession()) ProcessPendingStreamResets();
    if (HasLiveSession()) ProcessPendingGoaway();
  }
  // Stream closes, protocol resets, and server SETTINGS can open admission
  // slots (or finish a GOAWAY drain).
  if (HasLiveSession()) PumpPendingCalls();
  if (HasLiveSession() && !tls_read_wants_write_) FlushOutput();
  RearmKeepalive();
}

void ChannelImpl::ProcessPendingIgnoredConsumes() {
  if (pending_ignored_consumes_.empty() || h2_ == nullptr) return;
  auto consumes = std::move(pending_ignored_consumes_);
  pending_ignored_consumes_.clear();
  for (const auto& entry : consumes) {
    if (entry.first > 0 && entry.second > 0) {
      h2_->ConsumeStream(entry.first, entry.second);
    }
  }
  if (HasLiveSession() && !tls_read_wants_write_) FlushOutput();
}

void ChannelImpl::ProcessPendingProtocolResets() {
  if (pending_protocol_resets_.empty()) return;
  std::vector<uint64_t> resets = std::move(pending_protocol_resets_);
  pending_protocol_resets_.clear();
  bool any_reset = false;
  for (uint64_t cid : resets) {
    std::unique_ptr<CallState> call = ExtractActiveCall(cid);
    if (!call) continue;
    last_call_activity_ = steady_clock::now();
    if (call->deadline_timer() != 0) loop_.CancelTimer(call->deadline_timer());
    const int32_t sid = call->stream_id();
    if (h2_ != nullptr && sid > 0) {
      h2_->DetachStream(sid);
      h2_->ResetStream(sid, Http2Session::kHttp2Cancel);
      any_reset = true;
    }
  }
  if (any_reset && HasLiveSession() && !tls_read_wants_write_) {
    // Flush RST_STREAM before PumpPendingCalls so nghttp2 frees the stream.
    FlushOutput();
  }
}

void ChannelImpl::ProcessPendingStreamResets() {
  if (pending_stream_resets_.empty()) return;
  std::vector<int32_t> resets = std::move(pending_stream_resets_);
  pending_stream_resets_.clear();
  bool any_reset = false;
  for (int32_t sid : resets) {
    if (h2_ != nullptr && sid > 0) {
      h2_->ResetStream(sid, Http2Session::kHttp2Cancel);
      any_reset = true;
    }
  }
  if (any_reset && HasLiveSession() && !tls_read_wants_write_) {
    FlushOutput();
  }
}

void ChannelImpl::ProcessPendingGoaway() {
  if (!pending_goaway_process_ || !HasLiveSession()) return;
  pending_goaway_process_ = false;

  // 1. Queued calls stay queued for the replacement connection (§4.4,
  //    gRFC A62): a graceful GOAWAY must not fail RPCs that never started.

  // 2. Streams above last_stream_id were never processed by the server; fail
  //    them now rather than waiting out the drain. (nghttp2 normally already
  //    closed them with REFUSED_STREAM; this covers any it did not.)
  for (size_t i = 0; i < active_calls_.size();) {
    if (active_calls_[i]->stream_id() <= goaway_last_stream_id_) {
      ++i;
      continue;
    }
    std::unique_ptr<CallState> call = std::move(active_calls_[i]);
    if (i + 1 < active_calls_.size()) {
      active_calls_[i] = std::move(active_calls_.back());
    }
    active_calls_.pop_back();
    if (call->deadline_timer() != 0) loop_.CancelTimer(call->deadline_timer());
    if (call->stream_id() > 0) {
      h2_->DetachStream(call->stream_id());
      h2_->ResetStream(call->stream_id(), Http2Session::kHttp2Cancel);
    }
    if (!call->TryPreemptTerminal()) call->FailLocal(StatusCode::kUnavailable, goaway_detail_);
  }

  // 3. Nothing left to drain: replace the connection now.
  if (active_calls_.empty()) {
    EnterTransientFailure(goaway_detail_);
    return;
  }

  // 4. Bounded drain of streams <= last_stream_id (armed once across
  //    repeated GOAWAY frames).
  if (goaway_drain_timer_ == 0) {
    goaway_drain_timer_ =
        loop_.AddTimer(std::max(options_.goaway_drain_timeout, milliseconds(0)), [this] {
          goaway_drain_timer_ = 0;
          if (HasLiveSession() && goaway_received_) {
            EnterTransientFailure("GOAWAY drain timeout exceeded");
          }
        });
  }
}

void ChannelImpl::FailPendingCall(PendingCall& pc, StatusCode code, const std::string& message) {
  if (pc.deadline_timer != 0) {
    loop_.CancelTimer(pc.deadline_timer);
    pc.deadline_timer = 0;
  }
  if (pc.completion->cancel_requested()) {
    CloseCompletionLocal(pc.completion, StatusCode::kCancelled, "Cancelled");
  } else if (pc.deadline.has_value() && steady_clock::now() >= *pc.deadline) {
    CloseCompletionLocal(pc.completion, StatusCode::kDeadlineExceeded, "Deadline Exceeded");
  } else {
    CloseCompletionLocal(pc.completion, code, message);
  }
}

void ChannelImpl::FailPendingCalls(StatusCode code, const std::string& message,
                                   bool keep_wait_for_ready) {
  auto pending = std::move(pending_calls_);
  pending_calls_.clear();
  for (PendingCall& pc : pending) {
    if (keep_wait_for_ready && pc.wait_for_ready) {
      pending_calls_.push_back(std::move(pc));
    } else {
      FailPendingCall(pc, code, message);
    }
  }
}

void ChannelImpl::FailActiveCalls(const std::string& message) {
  auto active = std::move(active_calls_);
  active_calls_.clear();
  for (auto& call : active) {
    if (h2_ != nullptr && call->stream_id() > 0) {
      h2_->DetachStream(call->stream_id());
    }
    if (call->deadline_timer() != 0) loop_.CancelTimer(call->deadline_timer());
    if (!call->TryPreemptTerminal()) {
      call->FailLocal(StatusCode::kUnavailable, message);
    }
  }
}

void ChannelImpl::FailDrainingCalls(const std::string& message) {
  auto draining = std::move(draining_calls_);
  draining_calls_.clear();
  for (auto& entry : draining) {
    if (entry.second->deadline_timer() != 0) loop_.CancelTimer(entry.second->deadline_timer());
    entry.second->FailLocal(StatusCode::kUnavailable, message);
  }
}

void ChannelImpl::OnCallReassemblyBytes(size_t bytes) { UpdateMax(max_reassembly_bytes_, bytes); }

void ChannelImpl::OnCallQueueDepth(size_t msgs, size_t bytes) {
  UpdateMax(max_queued_messages_, msgs);
  UpdateMax(max_queued_bytes_, bytes);
}

void ChannelImpl::OnCallProtocolError(uint64_t call_id) {
  pending_protocol_resets_.push_back(call_id);
}

void ChannelImpl::OnStreamResponseHeaders(void* ctx, Http2Session::ParsedHeaders&& headers,
                                          bool end_stream) {
  auto* call = static_cast<CallState*>(ctx);
  if (call != nullptr) call->OnParsedResponseHeaders(std::move(headers), end_stream);
}

void ChannelImpl::OnStreamTrailers(void* ctx, Http2Session::ParsedHeaders&& trailers) {
  auto* call = static_cast<CallState*>(ctx);
  if (call != nullptr) call->OnParsedTrailers(std::move(trailers));
}

void ChannelImpl::OnStreamData(void* ctx, const uint8_t* data, size_t len) {
  auto* call = static_cast<CallState*>(ctx);
  if (call != nullptr) {
    const size_t ignored = call->OnData(data, len);
    if (ignored > 0 && call->stream_id() > 0) {
      pending_ignored_consumes_.emplace_back(call->stream_id(), ignored);
    }
  }
}

void ChannelImpl::OnStreamResponseEndStream(void* ctx) {
  FinishActiveCall(static_cast<CallState*>(ctx), /*error_code=*/0, /*from_end_stream=*/true);
}

void ChannelImpl::OnStreamPeerReset(void* ctx, uint32_t /*error_code*/) {
  auto* call = static_cast<CallState*>(ctx);
  if (call != nullptr) call->OnPeerReset();
}

void ChannelImpl::OnStreamMetadataTooLarge(void* ctx) {
  auto* call = static_cast<CallState*>(ctx);
  if (call != nullptr) call->OnMetadataTooLarge();
}

size_t ChannelImpl::OnStreamPullCredit(void* ctx, bool mark_wakeup_if_zero) {
  auto* call = static_cast<CallState*>(ctx);
  return call != nullptr ? call->completion()->PullConsumedBytes(mark_wakeup_if_zero) : 0;
}

void ChannelImpl::OnStreamMarkCreditWanted(void* ctx) {
  auto* call = static_cast<CallState*>(ctx);
  if (call != nullptr) call->completion()->MarkReadWakeupNeeded();
}

void ChannelImpl::OnStreamClose(void* ctx, uint32_t error_code) {
  FinishActiveCall(static_cast<CallState*>(ctx), error_code, /*from_end_stream=*/false);
}

void ChannelImpl::FinishActiveCall(CallState* call, uint32_t error_code, bool from_end_stream) {
  if (call == nullptr) {
    SchedulePumpPendingCalls();
    return;
  }
  const uint64_t cid = call->call_id();
  std::unique_ptr<CallState> c = ExtractActiveCall(cid);
  if (!c) {
    SchedulePumpPendingCalls();
    return;
  }
  last_call_activity_ = steady_clock::now();
  const int32_t sid = c->stream_id();
  if (h2_ != nullptr && sid > 0) h2_->DetachStream(sid);
  // The wire RPC has finished; cancel the deadline timer immediately even if
  // buffered messages are still draining locally.
  if (c->deadline_timer() != 0) {
    loop_.CancelTimer(c->deadline_timer());
    c->set_deadline_timer(0);
  }
  // Resolve local cancel / expired deadline precedence at the terminal
  // transition so a late response arriving in the same drain turn cannot
  // beat an already-requested TryCancel() or elapsed local deadline (§5.6, §5.7).
  if (!c->TryPreemptTerminal()) {
    c->OnClose(error_code);
    if (c->is_draining()) {
      draining_calls_.emplace(cid, std::move(c));
    }
  }
  if (from_end_stream && h2_ != nullptr && sid > 0 && h2_->IsStreamLocalOpen(sid)) {
    // Server sent response END_STREAM while our request upload is still open
    // (e.g. zero request-body window + trailers-only error). Queue
    // RST_STREAM(CANCEL) once ReceiveBytes() unwinds to release the stream.
    pending_stream_resets_.push_back(sid);
  }
  // Deferred (we are inside an nghttp2 callback): admit queued calls into
  // the freed slot, finish a GOAWAY drain, and re-arm keepalive for the
  // 1 → 0 active-stream transition.
  SchedulePumpPendingCalls();
}

void ChannelImpl::SubmitCall(PendingCall pc) {
  // Every call counts as activity for the client idle timeout, however it
  // ends (upstream's idle filter counts call starts).
  const auto now = steady_clock::now();
  last_call_activity_ = now;
  auto cancel_pending_timer = [&] {
    if (pc.deadline_timer != 0) {
      loop_.CancelTimer(pc.deadline_timer);
      pc.deadline_timer = 0;
    }
  };

  if (pc.completion->cancel_requested()) {
    cancel_pending_timer();
    CloseCompletionLocal(pc.completion, StatusCode::kCancelled, "Cancelled");
    return;
  }
  if (state_ != ConnectivityState::kReady || h2_ == nullptr || goaway_received_) {
    cancel_pending_timer();
    CloseCompletionLocal(pc.completion, StatusCode::kUnavailable, "channel is not ready");
    return;
  }

  // grpc-timeout is computed here, not at call entry: a call that queued
  // while the channel was connecting must tell the server the time it has
  // *left*, not the time it started with. An expired deadline fails locally
  // without touching the wire, matching upstream's fail-fast.
  char timeout_buf[16];
  size_t timeout_len = 0;
  if (pc.deadline.has_value()) {
    if (*pc.deadline <= now) {
      cancel_pending_timer();
      CloseCompletionLocal(pc.completion, StatusCode::kDeadlineExceeded, "Deadline Exceeded");
      return;
    }
    const auto rem = std::chrono::duration_cast<std::chrono::nanoseconds>(*pc.deadline - now);
    timeout_len = EncodeGrpcTimeoutToBuf(rem, timeout_buf);
  }

  // Upstream SslCheckCallHost runs on every call's :authority (per-call or
  // channel default): its host must be covered by the server certificate
  // this connection verified. Fast-path when using the pre-verified channel
  // default authority.
  if (!pc.authority.empty() || !default_authority_verified_) {
    const std::string& call_authority = !pc.authority.empty() ? pc.authority : authority_;
    const std::string call_host = AuthorityHost(call_authority);
    // It also admits the security connector's target name (compared against
    // the raw :authority) when an SSL target name override is configured.
    const bool original_target = !options_.ssl_override_target_name.empty() &&
                                 call_authority == options_.ssl_override_target_name;
    if (WithoutRootDot(call_host) != sock_->tls_name() && !original_target &&
        !sock_->PeerMatchesHost(call_host)) {
      cancel_pending_timer();
      CloseCompletionLocal(pc.completion, StatusCode::kUnauthenticated,
                           "call host \"" + call_host + "\" does not match SSL server name");
      return;
    }
  }

  const uint64_t cid = pc.call_id;
  auto call =
      std::make_unique<CallState>(effective_max_receive_message_size_, pc.mode, pc.completion,
                                  options_.max_queued_messages, effective_max_queued_bytes_,
                                  CallState::Hooks{}, static_cast<CallState::Listener*>(this), cid);
  call->set_deadline_timer(pc.deadline_timer);
  call->set_deadline(pc.deadline);
  pc.deadline_timer = 0;

  Http2Session::HeaderList normalized_metadata;
  const Http2Session::HeaderList* extra_md = nullptr;
  if (!pc.metadata.empty()) {
    normalized_metadata = NormalizeOutgoingMetadata(pc.metadata);
    if (!normalized_metadata.empty()) extra_md = &normalized_metadata;
  }

  Http2Session::GrpcRequestHeaders req_headers;
  req_headers.authority = !pc.authority.empty() ? &pc.authority : &authority_;
  req_headers.authority_is_channel_lifetime = pc.authority.empty();
  req_headers.method_path = &pc.method_path;
  req_headers.user_agent = &user_agent_;
  req_headers.timeout_data = timeout_len > 0 ? timeout_buf : nullptr;
  req_headers.timeout_len = timeout_len;
  req_headers.extra_metadata = extra_md;

  h2_->OnCallsStarting(now);
  const int32_t stream_id = h2_->SubmitGrpcRequest(
      req_headers, std::move(pc.framed_body),
      /*manual_flow_control=*/pc.mode == CallMode::kServerStreaming, /*delegate=*/this, call.get());
  if (stream_id < 0) {
    if (call->deadline_timer() != 0) loop_.CancelTimer(call->deadline_timer());
    call->FailLocal(StatusCode::kUnavailable, h2_->call_error());
    return;
  }
  call->OnSubmitted(stream_id);
  if (peer_address_) pc.completion->SetPeerShared(peer_address_);
  connection_carried_call_ = true;
  last_call_activity_ = now;
  active_calls_.push_back(std::move(call));
  UpdateMax(max_active_calls_, active_calls_.size());
}

void ChannelImpl::FlushAfterOps() {
  if (needs_flush_) {
    needs_flush_ = false;
    if (HasLiveSession() && !tls_read_wants_write_) FlushOutput();
  }
  if (needs_rearm_keepalive_) {
    needs_rearm_keepalive_ = false;
    RearmKeepalive();
  }
}

void ChannelImpl::FlushOutput() {
  if (tls_read_wants_write_) return;
  // Check for waiting control ops/timers every 256 KiB so a huge outbound
  // payload cannot starve Shutdown, Cancel, or deadline timers; when no
  // control work is waiting, keep writing without extra poll(0) yields.
  constexpr size_t kMaxWriteBytesPerTurn = 256 * 1024;
  size_t bytes_written_this_turn = 0;
  while (HasLiveSession()) {
    // Shutdown() is pending: let DoShutdown() run without delay.
    if (shutting_down_.load(std::memory_order_acquire)) return;
    if (bytes_written_this_turn >= kMaxWriteBytesPerTurn) {
      if (!loop_.HasPendingWork(steady_clock::now())) {
        bytes_written_this_turn = 0;
      } else {
        // Control work or a due timer is waiting: yield before refilling h2_.
        if (!h2_->WantWrite()) {
          if (!h2_->error().empty()) {
            EnterTransientFailure(h2_->error());
          } else if (!h2_->WantRead()) {
            EnterTransientFailure(goaway_received_ ? goaway_detail_ : "HTTP/2 session terminated");
          }
          return;
        }
        // Resume after queued ops and due timers have run.
        if (!write_yield_pending_) {
          write_yield_pending_ = true;
          loop_.ScheduleNextTurn([this] {
            if (!write_yield_pending_) return;
            write_yield_pending_ = false;
            if (!HasLiveSession() || tls_write_pending_) return;
            FlushOutput();
            RearmKeepalive();
          });
        }
        return;
      }
    }
    size_t len = 0;
    const uint8_t* data = h2_->PendingOutput(&len);
    if (data == nullptr || len == 0) {
      tls_write_pending_ = false;
      tls_write_wants_read_ = false;
      if (!h2_->error().empty()) {
        EnterTransientFailure(h2_->error());
      } else if (!h2_->WantRead() && !h2_->WantWrite()) {
        EnterTransientFailure(goaway_received_ ? goaway_detail_ : "HTTP/2 session terminated");
      }
      return;
    }
    size_t written = 0;
    const TlsSocket::IoStatus st = sock_->Write(data, len, &written);
    if (st == TlsSocket::IoStatus::kOk) {
      tls_write_pending_ = false;
      tls_write_wants_read_ = false;
      h2_->ConsumeOutput(written);
      bytes_written_this_turn += written;
      continue;
    }
    if (st == TlsSocket::IoStatus::kWantWrite) {
      tls_write_pending_ = true;
      tls_write_wants_read_ = false;
      return;  // poll re-arms POLLOUT only until SSL_write_ex completes
    }
    if (st == TlsSocket::IoStatus::kWantRead) {
      tls_write_pending_ = true;
      tls_write_wants_read_ = true;
      return;  // wait for POLLIN and retry SSL_write_ex first
    }
    EnterTransientFailure(sock_->error().empty() ? "socket write failed" : sock_->error());
    return;
  }
}

void ChannelImpl::DrainSocket() {
  // Check for waiting control ops/timers every 256 KiB (16 x 16 KiB) so
  // sustained inbound traffic cannot starve Cancel, ReadConsumed, Shutdown,
  // or deadline timers; when no control work is waiting, keep draining until
  // the socket returns WANT_READ instead of forcing extra poll(0) turns.
  constexpr int kMaxChunksBeforeCheck = 16;
  uint8_t buf[16384];
  int chunks = 0;
  // Captured once at DrainSocket() entry for the first chunk's keepalive
  // liveness timestamp; subsequent chunks read a fresh clock.
  const auto turn_now = steady_clock::now();
  while (HasLiveSession()) {
    if (chunks >= kMaxChunksBeforeCheck) {
      if (shutting_down_.load(std::memory_order_acquire) ||
          loop_.HasPendingWork(steady_clock::now())) {
        if (!read_yield_pending_) {
          read_yield_pending_ = true;
          loop_.ScheduleNextTurn([this] {
            if (!read_yield_pending_) return;
            read_yield_pending_ = false;
            if (HasLiveSession()) OnSocketReady(POLLIN);
          });
        }
        return;
      }
      chunks = 0;
    }
    size_t n = 0;
    const TlsSocket::IoStatus st = sock_->Read(buf, sizeof(buf), &n);
    if (st == TlsSocket::IoStatus::kOk) {
      ++chunks;
      tls_read_wants_write_ = false;
      if (!h2_->ReceiveBytes(chunks == 1 ? turn_now : steady_clock::now(), buf, n)) {
        EnterTransientFailure(h2_->error());
        return;
      }
      if (!h2_->WantRead() && !h2_->WantWrite()) {
        // Nothing left to exchange on this connection (e.g. GOAWAY with no
        // streams left to drain): replace it.
        EnterTransientFailure(goaway_received_ ? goaway_detail_ : "HTTP/2 session terminated");
        return;
      }
      if (!pending_ignored_consumes_.empty()) {
        ProcessPendingIgnoredConsumes();
        if (!HasLiveSession() || (tls_write_pending_ && tls_write_wants_read_)) return;
      }
      continue;
    }
    if (st == TlsSocket::IoStatus::kWantRead) {
      tls_read_wants_write_ = false;
      return;
    }
    if (st == TlsSocket::IoStatus::kWantWrite) {
      tls_read_wants_write_ = true;
      return;  // poll arms POLLOUT and retries DrainSocket() on readiness
    }
    if (st == TlsSocket::IoStatus::kEof) {
      EnterTransientFailure("connection closed by server");
      return;
    }
    EnterTransientFailure(sock_->error().empty() ? "socket read failed" : sock_->error());
    return;
  }
}

void ChannelImpl::ArmIdleTimer() {
  if (idle_timer_ != 0) {
    loop_.CancelTimer(idle_timer_);
    idle_timer_ = 0;
  }
  if (options_.client_idle_timeout <= milliseconds(0) || state_ != ConnectivityState::kReady) {
    return;
  }
  const auto now = steady_clock::now();
  const auto due = last_call_activity_ + options_.client_idle_timeout;
  const auto delay = due > now ? due - now : steady_clock::duration::zero();
  idle_timer_ = loop_.AddTimer(delay, [this] {
    idle_timer_ = 0;
    if (!HasLiveSession() || state_ != ConnectivityState::kReady) return;
    const auto now = steady_clock::now();
    if (!active_calls_.empty() || !pending_calls_.empty()) {
      last_call_activity_ = now;  // busy: the idle clock starts after these
    } else if (now - last_call_activity_ >= options_.client_idle_timeout) {
      // Upstream client idle timeout: close with GOAWAY and go IDLE; the
      // next call reconnects. A voluntary close, never backoff-paced.
      connection_carried_call_ = true;
      h2_->Terminate();
      FlushOutput();
      if (HasLiveSession()) EnterTransientFailure("client idle timeout");
      return;
    }
    ArmIdleTimer();
  });
}

void ChannelImpl::RearmKeepalive() {
  if (state_ != ConnectivityState::kReady || h2_ == nullptr) return;
  const auto now = steady_clock::now();
  const auto deadline = h2_->NextKeepaliveDeadline(now);
  if (!deadline) {
    if (keepalive_timer_ != 0) {
      loop_.CancelTimer(keepalive_timer_);
      keepalive_timer_ = 0;
      keepalive_timer_due_.reset();
    }
    return;
  }
  // Lazy watchdog: when a timer is already armed for an earlier-or-equal
  // deadline, keep it instead of cancelling and re-inserting on every read or
  // RPC. When it fires, CheckKeepalive() observes the updated last_read_ and
  // RearmKeepalive() schedules the remaining interval.
  if (keepalive_timer_ != 0 && keepalive_timer_due_.has_value() &&
      *deadline >= *keepalive_timer_due_) {
    return;
  }
  if (keepalive_timer_ != 0) {
    loop_.CancelTimer(keepalive_timer_);
    keepalive_timer_ = 0;
    keepalive_timer_due_.reset();
  }
  const auto delay = *deadline > now ? *deadline - now : steady_clock::duration::zero();
  keepalive_timer_due_ = *deadline;
  keepalive_timer_ = loop_.AddTimer(delay, [this] {
    keepalive_timer_ = 0;
    keepalive_timer_due_.reset();
    if (state_ != ConnectivityState::kReady || h2_ == nullptr) return;
    // §5.2: runs with or without calls in flight (permit_without_calls).
    if (h2_->CheckKeepalive(steady_clock::now()) == Http2Session::KeepaliveAction::kDead) {
      EnterTransientFailure("keepalive timeout: no response from peer within keepalive_timeout");
      return;
    }
    FlushOutput();  // a queued PING must go out even if the loop is idle
    RearmKeepalive();
  });
}

void ChannelImpl::EnterTransientFailure(std::string detail) {
  if (state_ == ConnectivityState::kShutdown) return;
  // gRFC A62: losing an established (READY) connection — GOAWAY replace,
  // peer close, keepalive death, socket error — is not a failed connection
  // attempt. The channel goes IDLE and, if calls are queued, reconnects at
  // once without backoff; only a failed attempt enters TRANSIENT_FAILURE.
  //
  // Exception (anti-flap): a connection that never carried a stream and
  // was lost almost immediately after READY (e.g. a server that sends
  // SETTINGS then GOAWAY every time) counts as a failed attempt. The window is short (1 s, at most
  // the stability threshold, independent of the backoff) so a healthy server that closes idle
  // connections — e.g. MAX_CONNECTION_IDLE / MAX_CONNECTION_AGE — still just takes the channel to
  // IDLE, as upstream.
  const auto lost_at = steady_clock::now();
  const milliseconds flap_window = std::min(options_.ready_stability_threshold, milliseconds(1000));
  const bool unproductive_flap = state_ == ConnectivityState::kReady && !connection_carried_call_ &&
                                 lost_at - ready_at_ < flap_window;
  const bool lost_ready_connection = state_ == ConnectivityState::kReady && !unproductive_flap;
  SetState(lost_ready_connection ? ConnectivityState::kIdle : ConnectivityState::kTransientFailure);
  last_failure_detail_ = std::move(detail);

  // Captured before CancelTimersAndUnwatch() clears the flags: an SSL_read_ex
  // or SSL_write_ex awaiting retry forbids SSL_shutdown (OpenSSL's
  // pending-operation contract), so such a socket is closed abortively.
  const bool ssl_op_pending = tls_read_wants_write_ || tls_write_pending_;
  CancelTimersAndUnwatch();
  if (resolving_dns_) {
    resolver_.Invalidate();
    resolving_dns_ = false;
  }
  goaway_received_ = false;
  pending_goaway_process_ = false;
  goaway_too_many_pings_applied_ = false;
  goaway_last_stream_id_ = std::numeric_limits<int32_t>::max();
  pending_ignored_consumes_.clear();
  pending_protocol_resets_.clear();
  pending_stream_resets_.clear();
  // Safe: never reached from inside an Http2Session callback — ReceiveBytes /
  // PendingOutput report failure via return value first, and GOAWAY handling
  // is deferred to ProcessPendingGoaway().
  h2_.reset();
  if (sock_ != nullptr) {
    sock_->Close(/*graceful=*/!ssl_op_pending);
    sock_.reset();
  }

  FailActiveCalls(last_failure_detail_);
  // Wire-complete draining_calls_ already received all bytes and trailers;
  // they keep draining locally so a peer closing the socket right after
  // END_STREAM cannot clobber a completed RPC.

  if (lost_ready_connection) {
    // Every queued call (fail-fast included) waits for the new connection;
    // it fails only if that attempt fails (TRANSIENT_FAILURE).
    // The connection did useful work (or was READY long enough): reconnect
    // at once. Deferred so callers unwinding from the old transport never
    // observe a new one. Any flapping this allows is bounded by the call
    // rate, since every cycle carried at least one RPC.
    backoff_.OnConnectionLost(steady_clock::now());
    if (!pending_calls_.empty()) {
      loop_.ScheduleNextTurn([this] {
        if (state_ == ConnectivityState::kIdle && !pending_calls_.empty()) StartConnecting();
      });
    }
    return;
  }

  FailPendingCalls(StatusCode::kUnavailable, last_failure_detail_,
                   /*keep_wait_for_ready=*/true);

  // §5.3 / connection-backoff.md: the next attempt starts `backoff` after the
  // failed attempt *started*, so time already spent connecting counts.
  const auto now = steady_clock::now();
  const Backoff::Step step = backoff_.OnFailure(now);
  const auto elapsed = std::chrono::duration_cast<milliseconds>(now - attempt_started_);
  const milliseconds delay = step.delay > elapsed ? step.delay - elapsed : milliseconds(0);
  reconnect_timer_ = loop_.AddTimer(delay, [this] {
    reconnect_timer_ = 0;
    if (state_ == ConnectivityState::kTransientFailure) StartConnecting();
  });
}

void ChannelImpl::FatalLoopExit(std::string detail) {
  SetState(ConnectivityState::kShutdown);
  last_failure_detail_ = std::move(detail);
  {
    std::lock_guard<std::mutex> lock(terminal_error_mu_);
    terminal_error_ = last_failure_detail_;
  }
  const bool ssl_op_pending = tls_read_wants_write_ || tls_write_pending_;
  CancelTimersAndUnwatch();
  resolving_dns_ = false;
  resolver_.Shutdown(std::chrono::milliseconds(0));
  h2_.reset();
  if (sock_ != nullptr) {
    sock_->Close(/*graceful=*/!ssl_op_pending);
    sock_.reset();
  }
  tls_ctx_.reset();
  pending_ignored_consumes_.clear();
  pending_protocol_resets_.clear();
  pending_stream_resets_.clear();
  // The EventThread is exiting: nothing can drive draining calls further, so
  // fail them too rather than silently truncating unread messages with OK.
  FailActiveCalls(last_failure_detail_);
  FailDrainingCalls(last_failure_detail_);
  FailPendingCalls(StatusCode::kUnavailable, last_failure_detail_);
}

void ChannelImpl::CancelTimersAndUnwatch() {
  for (TimerId* t : {&connect_timer_, &keepalive_timer_, &reconnect_timer_, &goaway_drain_timer_,
                     &address_timer_, &idle_timer_}) {
    if (*t != 0) {
      loop_.CancelTimer(*t);
      *t = 0;
    }
  }
  keepalive_timer_due_.reset();
  read_yield_pending_ = false;
  write_yield_pending_ = false;
  pump_scheduled_ = false;
  needs_flush_ = false;
  needs_rearm_keepalive_ = false;
  default_authority_verified_ = false;
  tls_read_wants_write_ = false;
  tls_write_pending_ = false;
  tls_write_wants_read_ = false;
  loop_.UnwatchFd();
}

void ChannelImpl::DoShutdown() {
  // Only attempt the best-effort GOAWAY write if no OpenSSL read/write retry
  // is in flight (honoring OpenSSL's pending-operation contract).
  bool ssl_op_pending = tls_read_wants_write_ || tls_write_pending_;
  const bool can_send_goaway =
      HasLiveSession() && sock_->state() == TlsSocket::State::kConnected && !ssl_op_pending;
  SetState(ConnectivityState::kShutdown);
  DrainCancelQueue();  // settle already-requested cancels as CANCELLED
  CloseIncomingQueues(kShutDownMessage);
  ClearCancelQueue();
  CancelTimersAndUnwatch();

  const milliseconds budget = std::max(options_.shutdown_timeout, milliseconds(0));
  // Shutdown() stamped the absolute deadline before queuing us; ops that ran
  // ahead of DoShutdown() already consumed part of the budget.
  const int64_t deadline_ticks = shutdown_deadline_ns_.load(std::memory_order_acquire);
  const auto shutdown_deadline =
      deadline_ticks != 0 ? steady_clock::time_point(steady_clock::duration(deadline_ticks))
                          : SaturatingDeadline(steady_clock::now(), budget);

  // §5.7: unblock every waiter first, before any socket/DNS teardown.
  FailActiveCalls(kShutDownMessage);
  // Draining calls still hold undelivered messages in EventThread-owned
  // scanner_; because the EventThread is exiting, fail them with UNAVAILABLE
  // rather than silently truncating unread messages with Status::OK.
  FailDrainingCalls(kShutDownMessage);
  FailPendingCalls(StatusCode::kUnavailable, kShutDownMessage);

  // Never block on a hung getaddrinfo(): join an idle worker within a short
  // grace, detach a mid-resolve one (§4.1).
  resolving_dns_ = false;
  const auto now = steady_clock::now();
  const milliseconds remaining =
      shutdown_deadline > now ? std::chrono::duration_cast<milliseconds>(shutdown_deadline - now)
                              : milliseconds(0);
  const milliseconds sub_budget =
      std::max(std::min({milliseconds(50), budget / 4, remaining}), milliseconds(0));
  resolver_.Shutdown(sub_budget);

  if (can_send_goaway) {
    // Graceful close: GOAWAY(NO_ERROR) + flush bounded by a short sub-budget
    // (best-effort; no waiting for the peer).
    const auto close_deadline =
        std::min(shutdown_deadline, SaturatingDeadline(steady_clock::now(), sub_budget));
    h2_->Terminate();
    for (;;) {
      // Checked every iteration (also after kOk writes) so a peer that keeps
      // accepting bytes cannot stretch the flush past its budget.
      if (steady_clock::now() >= close_deadline) break;
      size_t len = 0;
      const uint8_t* data = h2_->PendingOutput(&len);
      if (data == nullptr || len == 0) break;
      size_t written = 0;
      const TlsSocket::IoStatus st = sock_->Write(data, len, &written);
      if (st == TlsSocket::IoStatus::kOk) {
        ssl_op_pending = false;
        h2_->ConsumeOutput(written);
        continue;
      }
      if (st != TlsSocket::IoStatus::kWantWrite && st != TlsSocket::IoStatus::kWantRead) break;
      // SSL_write_ex must be retried before any SSL_shutdown; if we give up
      // here the close has to be abortive.
      ssl_op_pending = true;
      const int rem_ms = RemainingMs(close_deadline);
      if (rem_ms <= 0) break;
      pollfd pfd{};
      pfd.fd = sock_->fd();
      pfd.events = st == TlsSocket::IoStatus::kWantWrite ? POLLOUT : POLLIN;
      if (poll(&pfd, 1, rem_ms) <= 0) break;
    }
  }
  h2_.reset();
  if (sock_ != nullptr) {
    sock_->Close(/*graceful=*/!ssl_op_pending);
    sock_.reset();
  }
  tls_ctx_.reset();
  pending_ignored_consumes_.clear();
  pending_protocol_resets_.clear();
  pending_stream_resets_.clear();
}

}  // namespace internal
}  // namespace egrpc
