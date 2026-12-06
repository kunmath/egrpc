// egrpc M6 integration probe (design §4.1, §4.2, §4.4, §5.2, §5.3, §5.7,
// §8/M6): reconnect + backoff, wait-for-ready admission, keepalive
// enforcement + ENHANCE_YOUR_CALM doubling, GOAWAY drain & replace, bounded
// clean shutdown, and call failure origin. Drives ChannelImpl directly (so
// tests can configure small backoff / keepalive / drain / shutdown budgets and
// inject a resolver) and the public grpcpp shim via the unmodified generated
// route_guide stubs. Driven by tests/test_reconnect.py, tests/test_shutdown.py
// and tests/test_keepalive.py against tests/server/h2_test_server.py.
//
// Usage:
//   egrpc_resilience_probe --host HOST --port PORT --ca CERT --mode MODE
//       [--initial-backoff-ms N] [--max-backoff-ms N] [--multiplier X]
//       [--jitter X] [--connect-timeout-ms N] [--ready-stability-ms N]
//       [--keepalive-time-ms N] [--keepalive-timeout-ms N]
//       [--goaway-drain-ms N] [--shutdown-timeout-ms N] [--deadline-ms N]
//       [--wait-ms N] [--cancel-after-ms N] [--addr-ports P1,P2,...]
//       [--payload-bytes N] [--permit-without-calls 0|1]
//       [--wait-for-ready 0|1] [--gap-ms N] [--paths P1,P2,...]
//       [--request-bytes N] [--post-wait-ms N] [--idle-timeout-ms N]
//       [--calls N]
//
// MODE: reconnect_after_drop | reconnect_after_restart |
//       wait_for_ready_matrix | wait_for_ready_late_server |
//       shim_wait_for_ready_reconnect | backoff_observe |
//       goaway_split_drain | goaway_drain_timeout |
//       keepalive_idle_reconnect | keepalive_too_many_pings |
//       cancel_origin_check | precancel_local_origin |
//       tls_addr_fallback | shutdown_active_and_outliving_reader |
//       shutdown_blackhole | shutdown_large_outbound | shutdown_hung_dns |
//       shutdown_graceful_goaway | call_loop | unary_paths |
//       multi_addr_prefers_last | multi_addr_once | sticky_tf |
//       reset_backoff | idle_timeout | preferred_needs_settings |
//       reset_while_ready | ready_drop_idle | idle_after_cancel |
//       idle_after_deadline | idle_after_rejected_call
//
// Output: line-buffered KEY=VALUE lines on stdout (status codes are numeric
// gRPC codes, origins are "local" / "server"), ending with DONE=1. Exit 0 when
// the scenario ran to completion (pytest asserts the values), 2 on usage error.

#include <arpa/inet.h>
#include <grpcpp/grpcpp.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "core/call_state.h"
#include "core/channel_impl.h"
#include "core/event_thread.h"
#include "route_guide.grpc.pb.h"
#include "route_guide.pb.h"
#include "transport/dns_resolver.h"
#include "transport/tls_socket.h"

namespace {

using egrpc::internal::CallCompletion;
using egrpc::internal::CallMode;
using egrpc::internal::ChannelImpl;
using egrpc::internal::ChannelOptions;
using egrpc::internal::StatusCode;
using egrpc::internal::StatusOrigin;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr char kGetFeature[] = "/routeguide.RouteGuide/GetFeature";
constexpr char kListFeatures[] = "/routeguide.RouteGuide/ListFeatures";

struct Args {
  std::string host = "localhost";
  uint16_t port = 0;
  std::string ca;
  std::string mode;
  int initial_backoff_ms = 150;
  int max_backoff_ms = 1000;
  double multiplier = 1.6;
  double jitter = 0.0;
  int connect_timeout_ms = 5000;
  int ready_stability_ms = 60000;
  int keepalive_time_ms = 300000;
  int keepalive_timeout_ms = 20000;
  int goaway_drain_ms = 400;
  int shutdown_timeout_ms = 1000;
  int deadline_ms = 5000;
  int wait_ms = 0;
  int cancel_after_ms = 150;
  std::vector<uint16_t> addr_ports;        // tls_addr_fallback: 127.0.0.1 ports, in order
  size_t payload_bytes = 2 * 1024 * 1024;  // shutdown_large_outbound request size
  bool permit_without_calls = false;       // ChannelOptions::http2 keepalive idle pings
  bool wait_for_ready = false;             // call_loop
  int gap_ms = 0;                          // call_loop: pause between calls
  std::vector<std::string> paths;          // unary_paths: one call per path, in order
  size_t request_bytes = 0;                // unary_paths: 0 = plain Point request
  int post_wait_ms = 0;                    // keepalive_*: idle after call 2
  int idle_timeout_ms = -1;                // ChannelOptions::client_idle_timeout; -1 = default
  int calls = 4;                           // ready_drop_idle: fail-fast calls after the idle wait
};

int64_t MsBetween(Clock::time_point from, Clock::time_point to) {
  return std::chrono::duration_cast<milliseconds>(to - from).count();
}

int64_t MsSince(Clock::time_point from) { return MsBetween(from, Clock::now()); }

std::optional<Clock::time_point> DeadlineIn(int ms) { return Clock::now() + milliseconds(ms); }

int Code(const CallCompletion::Result& r) { return static_cast<int>(r.code); }

// Deterministic readiness wait: polls `pred` every 5 ms, bounded by a 5 s
// safety cap (never reached on success). Returns the final predicate value.
bool PollUntil(const std::function<bool()>& pred, milliseconds cap = milliseconds(5000)) {
  const auto deadline = Clock::now() + cap;
  while (!pred()) {
    if (Clock::now() >= deadline) return pred();
    std::this_thread::sleep_for(milliseconds(5));
  }
  return true;
}

const char* OriginName(StatusOrigin o) { return o == StatusOrigin::kLocal ? "local" : "server"; }

const char* StateName(ChannelImpl::ConnectivityState s) {
  switch (s) {
    case ChannelImpl::ConnectivityState::kIdle:
      return "IDLE";
    case ChannelImpl::ConnectivityState::kConnecting:
      return "CONNECTING";
    case ChannelImpl::ConnectivityState::kReady:
      return "READY";
    case ChannelImpl::ConnectivityState::kTransientFailure:
      return "TRANSIENT_FAILURE";
    case ChannelImpl::ConnectivityState::kShutdown:
      return "SHUTDOWN";
  }
  return "UNKNOWN";
}

std::string PointBytes() {
  routeguide::Point pt;
  pt.set_latitude(409146138);
  pt.set_longitude(-746188906);
  std::string out;
  if (!pt.SerializeToString(&out)) out.clear();
  return out;
}

routeguide::Rectangle Rect() {
  routeguide::Rectangle rect;
  rect.mutable_lo()->set_latitude(1);
  rect.mutable_hi()->set_latitude(2);
  return rect;
}

std::string RectBytes() {
  std::string out;
  if (!Rect().SerializeToString(&out)) out.clear();
  return out;
}

// Feature name of a unary response, or "-" if absent/unparseable.
std::string FeatureName(const CallCompletion::Result& r) {
  if (r.code != StatusCode::kOk) return "-";
  routeguide::Feature f;
  if (!f.ParseFromString(r.response) || f.name().empty()) return "-";
  return f.name();
}

void PrintResult(const char* prefix, const CallCompletion::Result& r) {
  std::printf("%s_STATUS=%d\n", prefix, Code(r));
  std::printf("%s_ORIGIN=%s\n", prefix, OriginName(r.origin));
  std::printf("%s_NAME=%s\n", prefix, FeatureName(r).c_str());
}

ChannelOptions MakeOptions(const Args& a) {
  ChannelOptions o;
  o.initial_reconnect_backoff = milliseconds(a.initial_backoff_ms);
  o.max_reconnect_backoff = milliseconds(a.max_backoff_ms);
  o.reconnect_backoff_multiplier = a.multiplier;
  o.reconnect_backoff_jitter = a.jitter;
  o.connect_timeout = milliseconds(a.connect_timeout_ms);
  o.ready_stability_threshold = milliseconds(a.ready_stability_ms);
  o.http2.keepalive_time = milliseconds(a.keepalive_time_ms);
  o.http2.keepalive_timeout = milliseconds(a.keepalive_timeout_ms);
  o.http2.keepalive_permit_without_calls = a.permit_without_calls;
  o.goaway_drain_timeout = milliseconds(a.goaway_drain_ms);
  o.shutdown_timeout = milliseconds(a.shutdown_timeout_ms);
  if (a.idle_timeout_ms >= 0) o.client_idle_timeout = milliseconds(a.idle_timeout_ms);
  return o;
}

std::unique_ptr<ChannelImpl> MakeChannel(const Args& a, ChannelOptions opts) {
  egrpc::internal::TlsConfig tls;
  tls.ca_bundle_path = a.ca;
  return std::make_unique<ChannelImpl>(a.host, a.port, std::move(tls), std::move(opts));
}

CallCompletion::Result Unary(ChannelImpl& ch, int deadline_ms, bool wait_for_ready,
                             const std::string& path = kGetFeature) {
  return ch.UnaryCall(path, PointBytes(), {}, DeadlineIn(deadline_ms), wait_for_ready);
}

// Field 1 (latitude, varint) followed by a huge unknown length-delimited
// field: still a parseable Point, but ~`payload_bytes` on the wire.
std::string BigPointBytes(size_t payload_bytes) {
  std::string big = PointBytes();
  big.push_back(static_cast<char>((15 << 3) | 2));  // field 15, wire type 2
  size_t n = payload_bytes;
  while (n >= 0x80) {
    big.push_back(static_cast<char>((n & 0x7f) | 0x80));
    n >>= 7;
  }
  big.push_back(static_cast<char>(n));
  big.append(payload_bytes, 'x');
  return big;
}

// Status message with newlines flattened so it fits one KEY=VALUE line.
std::string OneLine(std::string s) {
  std::replace(s.begin(), s.end(), '\n', ' ');
  std::replace(s.begin(), s.end(), '\r', ' ');
  return s.empty() ? "-" : s;
}

std::string ReadFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

std::shared_ptr<grpc::Channel> MakeShimChannel(const Args& a) {
  grpc::SslCredentialsOptions ssl;
  ssl.pem_root_certs = ReadFile(a.ca);
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, a.initial_backoff_ms);
  args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, a.max_backoff_ms);
  args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, a.connect_timeout_ms);
  return grpc::CreateCustomChannel(a.host + ":" + std::to_string(a.port), grpc::SslCredentials(ssl),
                                   args);
}

routeguide::Point ShimPoint() {
  routeguide::Point pt;
  pt.set_latitude(409146138);
  pt.set_longitude(-746188906);
  return pt;
}

// Waits on a CallCompletion from a helper thread and records when it closed.
class Waiter {
 public:
  explicit Waiter(std::shared_ptr<CallCompletion> c)
      : completion_(std::move(c)), thread_([this] {
          result_ = completion_->Wait();
          end_ = Clock::now();
        }) {}
  ~Waiter() { Join(); }
  Waiter(const Waiter&) = delete;
  Waiter& operator=(const Waiter&) = delete;

  void Join() {
    if (thread_.joinable()) thread_.join();
  }
  // Valid after Join().
  const CallCompletion::Result& result() const { return result_; }
  Clock::time_point end() const { return end_; }

 private:
  std::shared_ptr<CallCompletion> completion_;
  CallCompletion::Result result_;
  Clock::time_point end_;
  std::thread thread_;  // last: started after the other members exist
};

// Client-side start time of every connect attempt, for backoff pacing checks
// (server accept timestamps carry connect + server scheduling skew that
// sanitizer builds inflate). Two upper bounds on attempt k's start are kept:
// the k-th call of the resolver hook (every attempt re-resolves first thing;
// the k-th resolution belongs to attempt k or a later one) and when a 0.25 ms
// poller saw connect_attempts() reach k. Both are >= the true start, so their
// minimum is the tighter estimate.
class AttemptClock {
 public:
  AttemptClock() : state_(std::make_shared<State>()) {}
  ~AttemptClock() { Stop(); }
  AttemptClock(const AttemptClock&) = delete;
  AttemptClock& operator=(const AttemptClock&) = delete;

  // Install as ChannelOptions::resolve_fn (wraps the real blocking resolver).
  // Owns its state: resolver helper threads may outlive this object.
  egrpc::internal::DnsResolver::ResolveFn Resolver() const {
    return [state = state_](const std::string& host, uint16_t port) {
      {
        std::lock_guard<std::mutex> lock(state->mu);
        state->resolved.push_back(Clock::now());
      }
      return egrpc::internal::ResolveBlocking(host, port);
    };
  }

  // Starts the poller; Stop() before the channel is shut down.
  void Watch(const ChannelImpl& ch) {
    poller_ = std::thread([this, &ch] {
      uint64_t seen = 0;
      while (!stop_.load()) {
        const uint64_t n = ch.connect_attempts();
        if (n > seen) {
          const auto now = Clock::now();
          for (; seen < n; ++seen) polled_.push_back(now);
        }
        std::this_thread::sleep_for(std::chrono::microseconds(250));
      }
    });
  }

  void Stop() {
    stop_.store(true);
    if (poller_.joinable()) poller_.join();
  }

  // Valid after Stop(): attempt start times in ms since `origin`.
  std::string Joined(Clock::time_point origin) const {
    std::vector<Clock::time_point> resolved;
    {
      std::lock_guard<std::mutex> lock(state_->mu);
      resolved = state_->resolved;
    }
    std::string out;
    const size_t n = std::max(resolved.size(), polled_.size());
    for (size_t i = 0; i < n; ++i) {
      Clock::time_point t;
      if (i < resolved.size() && i < polled_.size()) {
        t = std::min(resolved[i], polled_[i]);
      } else {
        t = i < resolved.size() ? resolved[i] : polled_[i];
      }
      const double ms = std::chrono::duration<double, std::milli>(t - origin).count();
      char buf[32];
      std::snprintf(buf, sizeof(buf), "%.2f", ms);
      if (!out.empty()) out += ",";
      out += buf;
    }
    return out.empty() ? "-" : out;
  }

 private:
  struct State {
    std::mutex mu;
    std::vector<Clock::time_point> resolved;
  };
  std::shared_ptr<State> state_;
  std::atomic<bool> stop_{false};
  std::vector<Clock::time_point> polled_;  // poller thread only until Stop()
  std::thread poller_;
};

// --- Reconnect / wait-for-ready ---------------------------------------------

int RunReconnectAfterDrop(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  PrintResult("CALL1", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// Call 1 on the first server; then blocks until pytest writes a line on stdin
// (after restarting the server on the same port); then a wait-for-ready call 2.
int RunReconnectAfterRestart(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  PrintResult("CALL1", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  std::printf("READY_FOR_RESTART=1\n");
  std::fflush(stdout);
  char line[64];
  if (std::fgets(line, sizeof(line), stdin) == nullptr) {
    std::fprintf(stderr, "stdin closed before restart signal\n");
    ch->Shutdown();
    return 1;
  }
  std::printf("STATE_BEFORE_CALL2=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS_BEFORE_CALL2=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// Against a port nothing listens on, with a long backoff so the channel stays
// in TRANSIENT_FAILURE for the whole scenario.
int RunWaitForReadyMatrix(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));

  const auto r1 = Unary(*ch, 5000, /*wait_for_ready=*/false);
  std::printf("CALL1_STATUS=%d\n", Code(r1));
  std::printf("CALL1_ORIGIN=%s\n", OriginName(r1.origin));
  std::printf("STATE_AFTER_CALL1=%s\n", StateName(ch->state()));

  auto t = Clock::now();
  const auto ff = Unary(*ch, 5000, /*wait_for_ready=*/false);
  std::printf("FF_STATUS=%d\n", Code(ff));
  std::printf("FF_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("FF_ORIGIN=%s\n", OriginName(ff.origin));

  t = Clock::now();
  const auto wd = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true);
  std::printf("WFR_DEADLINE_STATUS=%d\n", Code(wd));
  std::printf("WFR_DEADLINE_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("WFR_DEADLINE_ORIGIN=%s\n", OriginName(wd.origin));

  t = Clock::now();
  auto h = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(10000),
                         /*preallocated_id=*/0, /*prebound_completion=*/nullptr,
                         /*wait_for_ready=*/true);
  std::thread canceller([&] {
    std::this_thread::sleep_for(milliseconds(a.cancel_after_ms));
    ch->CancelCall(h.completion);
  });
  const auto& wc = h.completion->Wait();
  const int64_t cancel_elapsed = MsSince(t);
  canceller.join();
  std::printf("WFR_CANCEL_STATUS=%d\n", Code(wc));
  std::printf("WFR_CANCEL_ELAPSED_MS=%lld\n", static_cast<long long>(cancel_elapsed));
  std::printf("WFR_CANCEL_ORIGIN=%s\n", OriginName(wc.origin));
  std::printf("STATE_AT_END=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

int RunWaitForReadyLateServer(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  const auto t = Clock::now();
  auto h = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(a.deadline_ms),
                         /*preallocated_id=*/0, /*prebound_completion=*/nullptr,
                         /*wait_for_ready=*/true);
  // Tell pytest (deterministically) that at least one connect has already
  // been attempted and failed, i.e. the channel has been in
  // TRANSIENT_FAILURE, before it starts the server.
  const bool attempted = PollUntil([&] {
    return ch->state() == ChannelImpl::ConnectivityState::kTransientFailure ||
           ch->connect_attempts() >= 2;
  });
  std::printf("CONNECT_ATTEMPTED=%d\n", attempted ? 1 : 0);
  std::fflush(stdout);
  const CallCompletion::Result r = h.completion->Wait();
  std::printf("ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("STATUS=%d\n", Code(r));
  std::printf("ORIGIN=%s\n", OriginName(r.origin));
  std::printf("NAME=%s\n", FeatureName(r).c_str());
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// Public generated stub + GRPC_ARG_*_RECONNECT_BACKOFF_MS + set_wait_for_ready.
int RunShimWaitForReadyReconnect(const Args& a) {
  auto channel = MakeShimChannel(a);
  auto stub = routeguide::RouteGuide::NewStub(channel);
  const routeguide::Point pt = ShimPoint();

  {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(a.deadline_ms));
    routeguide::Feature f;
    const grpc::Status s = stub->GetFeature(&ctx, pt, &f);
    std::printf("CALL1_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("CALL1_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
  }
  {
    // Fail-fast call right after the READY connection was lost (gRFC A62:
    // the channel is IDLE, not in backoff, and reconnects for this call).
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(a.deadline_ms));
    routeguide::Feature f;
    const auto t = Clock::now();
    const grpc::Status s = stub->GetFeature(&ctx, pt, &f);
    std::printf("CALLFF_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("CALLFF_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
    std::printf("CALLFF_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
    std::printf("CALLFF_NAME=%s\n", f.name().empty() ? "-" : f.name().c_str());
  }
  {
    grpc::ClientContext ctx;
    ctx.set_wait_for_ready(true);
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(a.deadline_ms));
    routeguide::Feature f;
    const grpc::Status s = stub->GetFeature(&ctx, pt, &f);
    std::printf("CALL2_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("CALL2_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
    std::printf("CALL2_NAME=%s\n", f.name().empty() ? "-" : f.name().c_str());
  }
  stub.reset();
  channel.reset();
  return 0;
}

// Triggers the first connect, then lets the background reconnect loop run
// for --wait-ms; pytest inspects the server's per-connection timestamps.
int RunBackoffObserve(const Args& a) {
  AttemptClock attempts;
  ChannelOptions opts = MakeOptions(a);
  opts.resolve_fn = attempts.Resolver();
  auto ch = MakeChannel(a, std::move(opts));
  const auto t0 = Clock::now();
  attempts.Watch(*ch);
  const auto r = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  std::printf("CALL1_STATUS=%d\n", Code(r));
  std::this_thread::sleep_for(milliseconds(a.wait_ms));
  attempts.Stop();
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  std::printf("ATTEMPT_STARTS_MS=%s\n", attempts.Joined(t0).c_str());
  const auto t = Clock::now();
  ch->Shutdown();
  std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(MsSince(t)));
  return 0;
}

// --- GOAWAY drain & replace (§4.2) ------------------------------------------

int RunGoawaySplitDrain(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  const auto t0 = Clock::now();
  // Posted in order from one thread: FIFO admission puts call 1 on stream 1
  // and call 2 on stream 3 of the first connection.
  auto h1 = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(10000));
  auto h2 = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(10000));
  Waiter w1(h1.completion);
  Waiter w2(h2.completion);
  w1.Join();
  w2.Join();
  PrintResult("CALL1", w1.result());
  std::printf("CALL1_ELAPSED_MS=%lld\n", static_cast<long long>(MsBetween(t0, w1.end())));
  PrintResult("CALL2", w2.result());
  std::printf("CALL2_ELAPSED_MS=%lld\n", static_cast<long long>(MsBetween(t0, w2.end())));
  PrintResult("CALL3", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

int RunGoawayDrainTimeout(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  const auto t0 = Clock::now();
  const auto r1 = ch->UnaryCall(kGetFeature, PointBytes(), {}, DeadlineIn(10000));
  std::printf("CALL1_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t0)));
  PrintResult("CALL1", r1);
  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// --- Keepalive (§5.2) -------------------------------------------------------

int RunKeepaliveIdleReconnect(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  PrintResult("CALL1", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  // Zero calls in flight from here on: only keepalive can notice the
  // blackholed connection and drive the reconnect.
  std::this_thread::sleep_for(milliseconds(a.wait_ms));
  std::printf("STATE_BEFORE_CALL2=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS_BEFORE_CALL2=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

int RunKeepaliveTooManyPings(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  std::printf("INITIAL_KEEPALIVE_MS=%lld\n",
              static_cast<long long>(ch->effective_keepalive_time().count()));
  PrintResult("CALL1", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  std::this_thread::sleep_for(milliseconds(a.wait_ms));
  std::printf("EFFECTIVE_KEEPALIVE_MS=%lld\n",
              static_cast<long long>(ch->effective_keepalive_time().count()));
  std::printf("CONNECT_ATTEMPTS_BEFORE_CALL2=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true));
  // Optional idle period on the replacement connection (keepalive spacing).
  if (a.post_wait_ms > 0) std::this_thread::sleep_for(milliseconds(a.post_wait_ms));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// --- Failure origin (§4.6 prerequisite) ---------------------------------------

int RunCancelOriginCheck(const Args& a) {
  {
    auto ch = MakeChannel(a, MakeOptions(a));

    // Local TryCancel of a stream the server holds open.
    auto h = ch->StartCall(CallMode::kServerStreaming, "/test.Stream/Stall", RectBytes(), {},
                           DeadlineIn(10000));
    h.completion->WaitForInitialMetadata();
    ch->CancelCall(h.completion);
    const auto& rl = h.completion->Wait();
    std::printf("LOCAL_STATUS=%d\n", Code(rl));
    std::printf("LOCAL_ORIGIN=%s\n", OriginName(rl.origin));

    // Server-originated CANCELLED via grpc-status trailers.
    const auto rs = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
    std::printf("SERVER_STATUS=%d\n", Code(rs));
    std::printf("SERVER_ORIGIN=%s\n", OriginName(rs.origin));
    std::printf("SERVER_MESSAGE=%s\n", rs.message.c_str());

    // Server-originated CANCELLED via RST_STREAM(CANCEL).
    const auto rr = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false, "/test.Stream/RstCancel");
    std::printf("SERVER_RST_STATUS=%d\n", Code(rr));
    std::printf("SERVER_RST_ORIGIN=%s\n", OriginName(rr.origin));
    ch->Shutdown();
  }

  // Same distinction through the public shim (ClientContext::egrpc_status_is_local).
  auto channel = MakeShimChannel(a);
  auto stub = routeguide::RouteGuide::NewStub(channel);
  {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(a.deadline_ms));
    routeguide::Feature f;
    const grpc::Status s = stub->GetFeature(&ctx, ShimPoint(), &f);
    std::printf("SHIM_SERVER_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("SHIM_SERVER_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
  }
  {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(10000));
    auto reader = stub->ListFeatures(&ctx, Rect());
    std::thread canceller([&] {
      std::this_thread::sleep_for(milliseconds(a.cancel_after_ms));
      ctx.TryCancel();
    });
    routeguide::Feature f;
    const bool read_ok = reader->Read(&f);
    canceller.join();
    const grpc::Status s = reader->Finish();
    std::printf("SHIM_LOCAL_READ_OK=%d\n", read_ok ? 1 : 0);
    std::printf("SHIM_LOCAL_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("SHIM_LOCAL_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
  }
  stub.reset();
  channel.reset();
  return 0;
}

// --- Shutdown (§5.7) ----------------------------------------------------------

int RunShutdownActiveAndOutlivingReader(const Args& a) {
  // Both parts run against the stall_after_headers server: it sends initial
  // response HEADERS only once a request stream has fully arrived (and was
  // recorded), then holds the stream open forever. Observing initial
  // metadata on the client therefore proves, without sleeps or polling of
  // client-internal counters, that the server has the request.
  //
  // Part A — public API: a ClientReader outlives its Channel while another
  // thread is blocked in Read().
  {
    std::shared_ptr<grpc::Channel> channel = MakeShimChannel(a);
    auto stub = routeguide::RouteGuide::NewStub(channel);
    grpc::ClientContext rctx;
    // Safety bound only (never reached on success): a broken server turns
    // into a DEADLINE_EXCEEDED assertion failure instead of a hung probe.
    rctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    auto reader = stub->ListFeatures(&rctx, Rect());
    reader->WaitForInitialMetadata();  // server received the request
    bool read_ok = true;
    Clock::time_point read_end;
    std::promise<void> reader_started;
    std::future<void> reader_started_f = reader_started.get_future();
    std::thread reader_thread([&] {
      routeguide::Feature f;
      reader_started.set_value();
      read_ok = reader->Read(&f);
      read_end = Clock::now();
    });
    const bool entered =
        reader_started_f.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    std::printf("PART_A_SYNC=%d\n", entered ? 1 : 0);
    const auto drop_start = Clock::now();
    stub.reset();
    channel.reset();  // last reference: ~Channel shuts the channel down
    const int64_t drop_ms = MsSince(drop_start);
    reader_thread.join();
    std::printf("CHANNEL_DROP_MS=%lld\n", static_cast<long long>(drop_ms));
    std::printf("READER_READ_OK=%d\n", read_ok ? 1 : 0);
    // The server never sends DATA: Read() can only return once the channel
    // is dropped.
    std::printf("READER_ENDED_AFTER_DROP=%d\n", read_end >= drop_start ? 1 : 0);
    std::printf("READER_UNBLOCK_MS=%lld\n",
                static_cast<long long>(MsBetween(drop_start, read_end)));
    routeguide::Feature f2;
    std::printf("READER_READ_AGAIN_OK=%d\n", reader->Read(&f2) ? 1 : 0);
    const grpc::Status s = reader->Finish();
    std::printf("READER_FINISH_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("READER_FINISH_LOCAL=%d\n", rctx.egrpc_status_is_local() ? 1 : 0);
    reader.reset();  // destroyed after the channel: must be safe
  }

  // Part B — Shutdown() with an active stream (blocked reader), an active
  // unary call, and a wait-for-ready call queued behind a 2-stream cap.
  ChannelOptions opts = MakeOptions(a);
  opts.http2.max_concurrent_streams = 2;
  auto ch = MakeChannel(a, std::move(opts));
  // 10 s deadlines are a safety bound only (never reached on success).
  auto hs =
      ch->StartCall(CallMode::kServerStreaming, kListFeatures, RectBytes(), {}, DeadlineIn(10000));
  auto hu = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(10000));
  // Initial metadata on both calls => the server received both requests and
  // both streams are open (stall_after_headers never closes them).
  hs.completion->WaitForInitialMetadata();
  hu.completion->WaitForInitialMetadata();
  const bool both_open = !hs.completion->is_done() && !hu.completion->is_done();
  const bool ready = ch->state() == ChannelImpl::ConnectivityState::kReady;
  // Both stream slots are taken: the wait-for-ready call is admitted to the
  // pending queue but cannot be submitted. Its HandleNewCall op is posted
  // here, synchronously, before Shutdown() appends DoShutdown(), so FIFO op
  // order has it queued when shutdown runs.
  auto hw = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(10000),
                          /*preallocated_id=*/0, /*prebound_completion=*/nullptr,
                          /*wait_for_ready=*/true);
  std::printf("PART_B_SYNC=%d\n", both_open && ready ? 1 : 0);
  std::printf("STATE_BEFORE_SHUTDOWN=%s\n", StateName(ch->state()));
  std::printf("WFR_DONE_BEFORE_SHUTDOWN=%d\n", hw.completion->is_done() ? 1 : 0);
  bool pop_ok = true;
  Clock::time_point pop_end;
  std::thread stream_reader([&] {
    std::string msg;
    size_t wire = 0;
    pop_ok = hs.completion->PopMessage(&msg, &wire);
    pop_end = Clock::now();
  });
  Waiter wu(hu.completion);
  Waiter ww(hw.completion);

  const auto t = Clock::now();
  ch->Shutdown();
  const int64_t shutdown_ms = MsSince(t);
  stream_reader.join();
  wu.Join();
  ww.Join();
  const auto& rs = hs.completion->Wait();
  std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(shutdown_ms));
  // Read after Shutdown() joined the EventThread: the final high-water mark,
  // so a wait-for-ready call that slipped past the cap would show as 3.
  std::printf("MAX_ACTIVE_CALLS=%zu\n", ch->max_active_calls());
  std::printf("STREAM_POP_OK=%d\n", pop_ok ? 1 : 0);
  std::printf("STREAM_STATUS=%d\n", Code(rs));
  std::printf("STREAM_ORIGIN=%s\n", OriginName(rs.origin));
  std::printf("UNARY_STATUS=%d\n", Code(wu.result()));
  std::printf("UNARY_ORIGIN=%s\n", OriginName(wu.result().origin));
  std::printf("WFR_STATUS=%d\n", Code(ww.result()));
  std::printf("WFR_ORIGIN=%s\n", OriginName(ww.result().origin));
  const int64_t unblock_max =
      std::max({MsBetween(t, pop_end), MsBetween(t, wu.end()), MsBetween(t, ww.end())});
  std::printf("UNBLOCK_MAX_MS=%lld\n", static_cast<long long>(unblock_max));
  const auto post = ch->UnaryCall(kGetFeature, PointBytes());
  std::printf("POST_SHUTDOWN_STATUS=%d\n", Code(post));
  return 0;
}

int RunShutdownBlackhole(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  auto h = ch->StartCall(CallMode::kServerStreaming, kListFeatures, RectBytes());
  h.completion->WaitForInitialMetadata();
  std::printf("INITIAL_METADATA=1\n");
  Waiter w(h.completion);
  const bool in_flight = PollUntil([&] {
    return ch->state() == ChannelImpl::ConnectivityState::kReady && ch->max_active_calls() >= 1;
  });
  std::printf("SYNC=%d\n", in_flight ? 1 : 0);
  const auto t = Clock::now();
  ch->Shutdown();
  const int64_t shutdown_ms = MsSince(t);
  w.Join();
  std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(shutdown_ms));
  std::printf("CALL_STATUS=%d\n", Code(w.result()));
  std::printf("CALL_ORIGIN=%s\n", OriginName(w.result().origin));
  std::printf("CALL_UNBLOCK_MS=%lld\n", static_cast<long long>(MsBetween(t, w.end())));
  return 0;
}

// Fix #2 regression: a large unary request is queued for output on a
// connection whose peer has stopped reading (shutdown_blackhole server: it
// answers the first stream's headers, then goes dead), and Shutdown() is
// called right after submission. Shutdown must stay bounded by
// shutdown_timeout no matter how much outbound data is pending.
int RunShutdownLargeOutbound(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  auto hs = ch->StartCall(CallMode::kServerStreaming, kListFeatures, RectBytes());
  hs.completion->WaitForInitialMetadata();
  std::printf("INITIAL_METADATA=1\n");

  std::string big = BigPointBytes(a.payload_bytes);
  std::printf("REQUEST_BYTES=%zu\n", big.size());

  auto hu = ch->StartCall(CallMode::kUnary, kGetFeature, std::move(big));
  Waiter ws(hs.completion);
  Waiter wu(hu.completion);
  const bool submitted = PollUntil([&] { return ch->max_active_calls() >= 2; });
  std::printf("SYNC=%d\n", submitted ? 1 : 0);

  const auto t = Clock::now();
  ch->Shutdown();
  const int64_t shutdown_ms = MsSince(t);
  ws.Join();
  wu.Join();
  std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(shutdown_ms));
  std::printf("STREAM_STATUS=%d\n", Code(ws.result()));
  std::printf("STREAM_ORIGIN=%s\n", OriginName(ws.result().origin));
  std::printf("UNARY_STATUS=%d\n", Code(wu.result()));
  std::printf("UNARY_ORIGIN=%s\n", OriginName(wu.result().origin));
  const int64_t unblock_max = std::max(MsBetween(t, ws.end()), MsBetween(t, wu.end()));
  std::printf("UNBLOCK_MAX_MS=%lld\n", static_cast<long long>(unblock_max));
  return 0;
}

// Fix #3: a ClientContext TryCancel()ed before the call is issued fails with
// CANCELLED and egrpc_status_is_local() == true through the unmodified
// generated stubs — unary (GetFeature) and server-streaming (ListFeatures) —
// and the call never reaches the transport (no connect attempt at all).
int RunPrecancelLocalOrigin(const Args& a) {
  auto owned = MakeChannel(a, MakeOptions(a));
  ChannelImpl* impl = owned.get();  // valid while `channel` lives
  std::shared_ptr<grpc::Channel> channel = grpc::Channel::FromImpl(std::move(owned));
  auto stub = routeguide::RouteGuide::NewStub(channel);
  {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(a.deadline_ms));
    ctx.TryCancel();
    routeguide::Feature f;
    f.set_name("untouched");
    const grpc::Status s = stub->GetFeature(&ctx, ShimPoint(), &f);
    std::printf("UNARY_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("UNARY_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
    std::printf("UNARY_RESPONSE=%s\n", f.name().c_str());
  }
  {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + milliseconds(a.deadline_ms));
    ctx.TryCancel();
    auto reader = stub->ListFeatures(&ctx, Rect());
    routeguide::Feature f;
    const bool read_ok = reader->Read(&f);
    const grpc::Status s = reader->Finish();
    std::printf("STREAM_READ_OK=%d\n", read_ok ? 1 : 0);
    std::printf("STREAM_STATUS=%d\n", static_cast<int>(s.error_code()));
    std::printf("STREAM_LOCAL=%d\n", ctx.egrpc_status_is_local() ? 1 : 0);
  }
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(impl->connect_attempts()));
  std::printf("STATE=%s\n", StateName(impl->state()));
  impl = nullptr;
  stub.reset();
  channel.reset();
  return 0;
}

// Fix #5: TlsSocket::StartConnect(host, {addr1, addr2, ...}) where earlier
// addresses accept TCP but fail the TLS handshake or ALPN must fall back to
// the next address. Drives the socket on an EventThread (its real production
// owner, which blocks SIGPIPE so peer-reset writes return EPIPE instead of
// killing the process) and re-watches the fd whenever address fallback opens
// a new socket.
const char* TlsStateName(egrpc::internal::TlsSocket::State s) {
  using S = egrpc::internal::TlsSocket::State;
  switch (s) {
    case S::kIdle:
      return "IDLE";
    case S::kTcpConnecting:
      return "TCP_CONNECTING";
    case S::kTlsHandshake:
      return "TLS_HANDSHAKE";
    case S::kConnected:
      return "CONNECTED";
    case S::kFailed:
      return "FAILED";
    case S::kClosed:
      return "CLOSED";
  }
  return "UNKNOWN";
}

int RunTlsAddrFallback(const Args& a) {
  using egrpc::internal::EventThread;
  using egrpc::internal::ResolvedAddress;
  using egrpc::internal::TimerId;
  using egrpc::internal::TlsSocket;

  std::vector<ResolvedAddress> addrs;
  for (uint16_t port : a.addr_ports) {
    ResolvedAddress ra;
    sockaddr_in sin{};
    sin.sin_family = AF_INET;
    sin.sin_port = htons(port);
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    std::memcpy(&ra.addr, &sin, sizeof(sin));
    ra.len = sizeof(sin);
    addrs.push_back(ra);
  }
  egrpc::internal::TlsConfig tls;
  tls.ca_bundle_path = a.ca;

  struct Outcome {
    bool connected = false;
    TlsSocket::State state = TlsSocket::State::kIdle;
    std::string alpn;
    int peer_port = 0;
    std::string error;
  };

  EventThread loop;
  if (!loop.Start()) {
    std::fprintf(stderr, "could not start event thread\n");
    return 1;
  }

  std::promise<Outcome> done;
  auto future = done.get_future();

  // State exclusively owned by the EventThread until loop.Stop() joins.
  struct State {
    TlsSocket sock;
    TimerId timer = 0;
    bool settled = false;
    std::function<void()> watch_socket;
  };
  auto st_owner = std::make_unique<State>();

  const bool posted = loop.Post([&loop, &a, &addrs, &tls, &done, s = st_owner.get()]() {
    auto finish = [&loop, &done, s](const std::string& override_error) {
      if (s->settled) return;
      s->settled = true;
      if (s->timer != 0) {
        loop.CancelTimer(s->timer);
        s->timer = 0;
      }
      loop.UnwatchFd();
      Outcome out;
      out.state = s->sock.state();
      out.connected = (out.state == TlsSocket::State::kConnected);
      if (out.connected) {
        out.alpn = s->sock.alpn();
        sockaddr_storage peer{};
        socklen_t len = sizeof(peer);
        if (getpeername(s->sock.fd(), reinterpret_cast<sockaddr*>(&peer), &len) == 0 &&
            peer.ss_family == AF_INET) {
          sockaddr_in sin{};
          std::memcpy(&sin, &peer, sizeof(sin));
          out.peer_port = ntohs(sin.sin_port);
        }
      }
      out.error = override_error.empty() ? s->sock.error() : override_error;
      s->sock.Close(/*graceful=*/false);
      done.set_value(std::move(out));
    };

    s->timer = loop.AddTimer(milliseconds(a.deadline_ms), [finish] { finish("connect timeout"); });

    if (!s->sock.StartConnect(a.host, addrs, tls)) {
      finish("");
      return;
    }

    s->watch_socket = [&loop, s, finish]() {
      loop.WatchFd(
          s->sock.fd(), [s] { return s->sock.DesiredPollEvents(); },
          [s, finish](short) {
            if (s->settled) return;
            const int prev_fd = s->sock.fd();
            const TlsSocket::IoStatus st = s->sock.ContinueConnect();
            if (st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite) {
              if (s->sock.fd() != prev_fd) s->watch_socket();
              return;
            }
            finish("");
          });
    };
    s->watch_socket();
  });

  if (!posted) {
    loop.Stop();
    std::fprintf(stderr, "event thread refused op\n");
    return 1;
  }

  Outcome out = future.get();
  loop.Stop([&] { st_owner.reset(); });

  std::replace(out.error.begin(), out.error.end(), '\n', ' ');
  std::printf("CONNECTED=%d\n", out.connected ? 1 : 0);
  std::printf("TLS_STATE=%s\n", TlsStateName(out.state));
  std::printf("ALPN=%s\n", out.connected ? out.alpn.c_str() : "-");
  std::printf("PEER_PORT=%d\n", out.peer_port);
  std::printf("ERROR=%s\n", out.error.empty() ? "-" : out.error.c_str());
  return 0;
}

// Latch shared between main and the injected resolver. `worker_gone` flips
// when the last copy of the resolver callable (held by the detached DNS
// worker thread) is destroyed.
struct HungDnsLatch {
  std::mutex mu;
  std::condition_variable cv;
  bool entered = false;
  bool released = false;
  bool worker_gone = false;
};

class ResolverSentinel {
 public:
  explicit ResolverSentinel(std::shared_ptr<HungDnsLatch> latch) : latch_(std::move(latch)) {}
  ~ResolverSentinel() {
    std::lock_guard<std::mutex> lock(latch_->mu);
    latch_->worker_gone = true;
    latch_->cv.notify_all();
  }
  ResolverSentinel(const ResolverSentinel&) = delete;
  ResolverSentinel& operator=(const ResolverSentinel&) = delete;

 private:
  std::shared_ptr<HungDnsLatch> latch_;
};

int RunShutdownHungDns(const Args& a) {
  auto latch = std::make_shared<HungDnsLatch>();
  bool entered = false;
  bool worker_exited = false;
  {
    ChannelOptions opts = MakeOptions(a);
    {
      auto sentinel = std::make_shared<ResolverSentinel>(latch);
      opts.resolve_fn = [latch, sentinel](const std::string&, uint16_t) {
        std::unique_lock<std::mutex> lock(latch->mu);
        latch->entered = true;
        latch->cv.notify_all();
        latch->cv.wait(lock, [&] { return latch->released; });
        egrpc::internal::ResolveResult r;
        r.error = "mock resolver released";
        return r;
      };
    }
    auto ch = MakeChannel(a, std::move(opts));
    opts.resolve_fn = nullptr;  // drop any copy left in the moved-from options

    auto h = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes());
    {
      std::unique_lock<std::mutex> lock(latch->mu);
      entered = latch->cv.wait_for(lock, std::chrono::seconds(5), [&] { return latch->entered; });
    }
    std::printf("RESOLVER_ENTERED=%d\n", entered ? 1 : 0);
    const auto t = Clock::now();
    ch->Shutdown();
    const int64_t shutdown_ms = MsSince(t);
    const auto& r = h.completion->Wait();
    std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(shutdown_ms));
    std::printf("CALL_STATUS=%d\n", Code(r));
    std::printf("CALL_ORIGIN=%s\n", OriginName(r.origin));
    std::printf("CALL_UNBLOCK_MS=%lld\n", static_cast<long long>(MsSince(t)));
    ch.reset();
  }
  // Release the hung lookup and wait for the detached worker to drop its
  // last copy of the resolver callable, so nothing outlives main().
  {
    std::unique_lock<std::mutex> lock(latch->mu);
    latch->released = true;
    latch->cv.notify_all();
    worker_exited =
        latch->cv.wait_for(lock, std::chrono::seconds(5), [&] { return latch->worker_gone; });
  }
  // Let the detached thread finish unwinding past its last destructor.
  std::this_thread::sleep_for(milliseconds(100));
  std::printf("WORKER_EXITED=%d\n", worker_exited ? 1 : 0);
  return 0;
}

int RunShutdownGracefulGoaway(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  PrintResult("CALL1", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  const auto t = Clock::now();
  ch->Shutdown();
  std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(MsSince(t)));
  return 0;
}

// --- Call loops / status edge cases / multi-address ---------------------------

// Issues unary GetFeature calls back to back (fail-fast unless
// --wait-for-ready 1, each with --deadline-ms, --gap-ms apart) for --wait-ms.
int RunCallLoop(const Args& a) {
  AttemptClock attempts;
  ChannelOptions opts = MakeOptions(a);
  opts.resolve_fn = attempts.Resolver();
  auto ch = MakeChannel(a, std::move(opts));
  attempts.Watch(*ch);
  const auto t0 = Clock::now();
  int calls = 0;
  int ok = 0;
  int failures = 0;
  std::string first_failure = "-";
  int first_failure_code = -1;
  int64_t first_failure_ms = -1;
  int64_t max_call_ms = 0;
  // At least one call, however short --wait-ms is.
  do {
    const auto tc = Clock::now();
    const auto r = Unary(*ch, a.deadline_ms, a.wait_for_ready);
    max_call_ms = std::max(max_call_ms, MsSince(tc));
    ++calls;
    if (r.code == StatusCode::kOk) {
      ++ok;
    } else {
      if (failures == 0) {
        first_failure = OneLine(r.message);
        first_failure_code = Code(r);
        first_failure_ms = MsSince(t0);
      }
      ++failures;
    }
    if (a.gap_ms > 0) std::this_thread::sleep_for(milliseconds(a.gap_ms));
  } while (MsSince(t0) < a.wait_ms);
  std::printf("CALLS=%d\n", calls);
  std::printf("OK_CALLS=%d\n", ok);
  std::printf("FAILURES=%d\n", failures);
  std::printf("FIRST_FAILURE_STATUS=%d\n", first_failure_code);
  std::printf("FIRST_FAILURE_MS=%lld\n", static_cast<long long>(first_failure_ms));
  std::printf("FIRST_FAILURE_MESSAGE=%s\n", first_failure.c_str());
  std::printf("MAX_CALL_MS=%lld\n", static_cast<long long>(max_call_ms));
  std::printf("STATE_AT_END=%s\n", StateName(ch->state()));
  attempts.Stop();
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  std::printf("ATTEMPT_STARTS_MS=%s\n", attempts.Joined(t0).c_str());
  ch->Shutdown();
  return 0;
}

// One fail-fast unary call per --paths entry, in order, on one channel. The
// request is a plain Point, or ~--request-bytes when > 0.
int RunUnaryPaths(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  int i = 0;
  for (const std::string& path : a.paths) {
    ++i;
    const std::string prefix = "CALL" + std::to_string(i);
    std::string request = a.request_bytes > 0 ? BigPointBytes(a.request_bytes) : PointBytes();
    const auto t = Clock::now();
    const auto r = ch->UnaryCall(path, std::move(request), {}, DeadlineIn(a.deadline_ms));
    const int64_t elapsed = MsSince(t);
    PrintResult(prefix.c_str(), r);
    std::printf("%s_ELAPSED_MS=%lld\n", prefix.c_str(), static_cast<long long>(elapsed));
    std::printf("%s_MESSAGE=%s\n", prefix.c_str(), OneLine(r.message).c_str());
  }
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  const auto t = Clock::now();
  ch->Shutdown();
  std::printf("SHUTDOWN_MS=%lld\n", static_cast<long long>(MsSince(t)));
  return 0;
}

// Resolver returns 127.0.0.1:<each --addr-ports entry>, in order. Call 1
// must connect via a later address; once the server drops that connection
// (channel IDLE), call 2 must reconnect to the address that worked first.
// Resolver returning 127.0.0.1:<each --addr-ports entry>, in order; counts
// lookups in `*resolves`.
egrpc::internal::DnsResolver::ResolveFn AddrPortsResolver(
    const Args& a, std::shared_ptr<std::atomic<int>> resolves) {
  using egrpc::internal::ResolvedAddress;
  using egrpc::internal::ResolveResult;
  std::vector<ResolvedAddress> addrs;
  for (uint16_t port : a.addr_ports) {
    ResolvedAddress ra;
    sockaddr_in sin{};
    sin.sin_family = AF_INET;
    sin.sin_port = htons(port);
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    std::memcpy(&ra.addr, &sin, sizeof(sin));
    ra.len = sizeof(sin);
    addrs.push_back(ra);
  }
  return [addrs, resolves](const std::string&, uint16_t) {
    resolves->fetch_add(1);
    ResolveResult r;
    r.addresses = addrs;
    return r;
  };
}

// One fail-fast unary call over the --addr-ports resolver.
int RunMultiAddrOnce(const Args& a) {
  auto resolves = std::make_shared<std::atomic<int>>(0);
  ChannelOptions opts = MakeOptions(a);
  opts.resolve_fn = AddrPortsResolver(a, resolves);
  auto ch = MakeChannel(a, std::move(opts));
  const auto t = Clock::now();
  const auto r = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  PrintResult("CALL1", r);
  std::printf("CALL1_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CALL1_MESSAGE=%s\n", OneLine(r.message).c_str());
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  std::printf("RESOLVES=%d\n", resolves->load());
  ch->Shutdown();
  return 0;
}

int RunMultiAddrPrefersLast(const Args& a) {
  auto resolves = std::make_shared<std::atomic<int>>(0);
  ChannelOptions opts = MakeOptions(a);
  opts.resolve_fn = AddrPortsResolver(a, resolves);
  auto ch = MakeChannel(a, std::move(opts));
  auto t = Clock::now();
  const auto r1 = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  PrintResult("CALL1", r1);
  std::printf("CALL1_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CALL1_MESSAGE=%s\n", OneLine(r1.message).c_str());
  const bool lost = PollUntil([&] { return ch->state() != ChannelImpl::ConnectivityState::kReady; },
                              milliseconds(5000));
  std::printf("CONNECTION_LOST=%d\n", lost ? 1 : 0);
  std::printf("STATE_BEFORE_CALL2=%s\n", StateName(ch->state()));
  t = Clock::now();
  const auto r2 = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  PrintResult("CALL2", r2);
  std::printf("CALL2_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CALL2_MESSAGE=%s\n", OneLine(r2.message).c_str());
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  std::printf("RESOLVES=%d\n", resolves->load());
  ch->Shutdown();
  return 0;
}

// --- Sticky TRANSIENT_FAILURE / backoff reset / idle timeout -----------------

// Blocks until pytest writes a line on stdin (after it changed the servers).
bool WaitForStdinLine() {
  std::fflush(stdout);
  char line[64];
  if (std::fgets(line, sizeof(line), stdin) == nullptr) {
    std::fprintf(stderr, "stdin closed before the continue signal\n");
    return false;
  }
  return true;
}

// Records every published connectivity state (from WaitForStateChange) on a
// helper thread, in order, starting with the current one.
class StateRecorder {
 public:
  // Returns once the current state has been recorded.
  explicit StateRecorder(ChannelImpl& ch) : ch_(ch), thread_([this] { Run(); }) {
    while (!sampled_.load()) std::this_thread::sleep_for(milliseconds(1));
  }
  ~StateRecorder() { Stop(); }
  StateRecorder(const StateRecorder&) = delete;
  StateRecorder& operator=(const StateRecorder&) = delete;

  void Stop() {
    stop_.store(true);
    if (thread_.joinable()) thread_.join();
  }
  // Valid after Stop(): comma-separated state names.
  std::string Joined() const {
    std::string out;
    for (const auto s : states_) {
      if (!out.empty()) out += ",";
      out += StateName(s);
    }
    return out;
  }

 private:
  void Run() {
    while (!stop_.load()) {
      const auto s = ch_.state();
      if (states_.empty() || states_.back() != s) states_.push_back(s);
      sampled_.store(true);
      ch_.WaitForStateChange(s, Clock::now() + milliseconds(20));
    }
  }

  ChannelImpl& ch_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> sampled_{false};
  std::vector<ChannelImpl::ConnectivityState> states_;
  std::thread thread_;  // last: started after the other members exist
};

// gRFC A62 sticky TRANSIENT_FAILURE against a peer that accepts TCP but never
// speaks TLS (each attempt fails at --connect-timeout-ms): the first
// fail-fast call fails at the connect timeout; the next attempt starts and
// the channel still reports TRANSIENT_FAILURE, so a fail-fast call fails at
// once while a wait-for-ready call queues. Then pytest makes the peer a
// real server (stdin signal) and the queued call succeeds.
int RunStickyTransientFailure(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  StateRecorder recorder(*ch);
  auto t = Clock::now();
  const auto r1 = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  std::printf("CALL1_STATUS=%d\n", Code(r1));
  std::printf("CALL1_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CALL1_MESSAGE=%s\n", OneLine(r1.message).c_str());
  std::printf("STATE_AFTER_CALL1=%s\n", StateName(ch->state()));

  const bool attempt2 = PollUntil([&] { return ch->connect_attempts() >= 2; });
  std::printf("ATTEMPT2_STARTED=%d\n", attempt2 ? 1 : 0);
  std::printf("STATE_DURING_ATTEMPT2=%s\n", StateName(ch->state()));

  auto hw = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(15000),
                          /*preallocated_id=*/0, /*prebound_completion=*/nullptr,
                          /*wait_for_ready=*/true);
  t = Clock::now();
  const auto ff = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  std::printf("FF_STATUS=%d\n", Code(ff));
  std::printf("FF_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("FF_ORIGIN=%s\n", OriginName(ff.origin));
  std::printf("FF_MESSAGE=%s\n", OneLine(ff.message).c_str());
  std::printf("CONNECT_ATTEMPTS_AT_FF=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  std::printf("STATE_AFTER_FF=%s\n", StateName(ch->state()));
  std::printf("WFR_DONE_BEFORE_SWITCH=%d\n", hw.completion->is_done() ? 1 : 0);
  std::printf("SWITCH=1\n");
  if (!WaitForStdinLine()) {
    ch->Shutdown();
    return 1;
  }
  t = Clock::now();
  const auto& wr = hw.completion->Wait();
  std::printf("WFR_AFTER_SWITCH_MS=%lld\n", static_cast<long long>(MsSince(t)));
  PrintResult("WFR", wr);
  std::printf("STATE_AT_END=%s\n", StateName(ch->state()));
  recorder.Stop();
  std::printf("STATES=%s\n", recorder.Joined().c_str());
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// ResetConnectionBackoff: call 1 fails against a closed port, leaving the
// channel in TRANSIENT_FAILURE with a long (--initial-backoff-ms) reconnect
// timer. pytest starts the server (stdin signal); the channel does not
// notice until ResetConnectionBackoff(), which reconnects at once.
int RunResetBackoff(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  const auto r1 = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  std::printf("CALL1_STATUS=%d\n", Code(r1));
  std::printf("STATE_AFTER_CALL1=%s\n", StateName(ch->state()));
  std::printf("READY_FOR_SERVER=1\n");
  if (!WaitForStdinLine()) {
    ch->Shutdown();
    return 1;
  }
  std::this_thread::sleep_for(milliseconds(a.wait_ms));
  std::printf("STATE_BEFORE_RESET=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS_BEFORE_RESET=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  const auto t = Clock::now();
  ch->ResetConnectionBackoff();
  const bool ready =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kReady; });
  std::printf("RESET_READY=%d\n", ready ? 1 : 0);
  std::printf("RESET_TO_READY_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CONNECT_ATTEMPTS_AFTER_RESET=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  // On a READY channel the reset only clears the backoff state.
  ch->ResetConnectionBackoff();
  std::this_thread::sleep_for(milliseconds(100));
  std::printf("STATE_AFTER_READY_RESET=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// Client idle timeout (--idle-timeout-ms): calls --gap-ms apart for
// --wait-ms keep one connection busy past the timeout; then the idle
// connection is closed (GOAWAY) and the channel goes IDLE without
// reconnecting; RequestConnect() (GetState(true)) connects again from IDLE;
// that unused connection idles out too; the next call reconnects.
int RunIdleTimeout(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  const auto t0 = Clock::now();
  int busy_calls = 0;
  int busy_failures = 0;
  std::string busy_names;
  while (MsSince(t0) < a.wait_ms) {
    const auto r = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
    ++busy_calls;
    if (r.code != StatusCode::kOk) ++busy_failures;
    if (!busy_names.empty()) busy_names += ",";
    busy_names += FeatureName(r);
    if (a.gap_ms > 0) std::this_thread::sleep_for(milliseconds(a.gap_ms));
  }
  const auto last_call_end = Clock::now() - milliseconds(a.gap_ms);
  std::printf("BUSY_CALLS=%d\n", busy_calls);
  std::printf("BUSY_FAILURES=%d\n", busy_failures);
  std::printf("BUSY_NAMES=%s\n", busy_names.c_str());
  std::printf("CONNECT_ATTEMPTS_AFTER_BUSY=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));

  const auto idle = ChannelImpl::ConnectivityState::kIdle;
  const bool went_idle = PollUntil([&] { return ch->state() == idle; });
  std::printf("WENT_IDLE=%d\n", went_idle ? 1 : 0);
  std::printf("IDLE_AFTER_MS=%lld\n", static_cast<long long>(MsSince(last_call_end)));
  std::this_thread::sleep_for(milliseconds(a.post_wait_ms));
  std::printf("STATE_AFTER_IDLE_WAIT=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS_WHILE_IDLE=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));

  ch->RequestConnect();
  const bool ready =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kReady; });
  std::printf("REQUEST_CONNECT_READY=%d\n", ready ? 1 : 0);
  std::printf("CONNECT_ATTEMPTS_AFTER_REQUEST=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  const auto t_ready = Clock::now();
  const bool idle_again = PollUntil([&] { return ch->state() == idle; });
  std::printf("IDLE_AGAIN=%d\n", idle_again ? 1 : 0);
  std::printf("IDLE_AGAIN_AFTER_MS=%lld\n", static_cast<long long>(MsSince(t_ready)));

  PrintResult("CALL2", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  std::printf("STATE_AFTER_CALL2=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// preferred_address_ is committed at SETTINGS, not at TLS completion.
// Resolver: [A, B] (--addr-ports). Phase 1: A rejects, B serves -> B is
// preferred; B's connection then drops (channel IDLE). Phase 2 (stdin):
// B rejects, A completes TLS + ALPN h2 but never sends SETTINGS -> call 2
// fails at the connect timeout. Phase 3 (stdin): B serves again; the
// wait-for-ready call 3 must reach B first (A must not have become
// preferred, or every attempt would stall on A).
int RunPreferredNeedsSettings(const Args& a) {
  auto resolves = std::make_shared<std::atomic<int>>(0);
  ChannelOptions opts = MakeOptions(a);
  opts.resolve_fn = AddrPortsResolver(a, resolves);
  auto ch = MakeChannel(a, std::move(opts));
  PrintResult("CALL1", Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false));
  const bool lost =
      PollUntil([&] { return ch->state() != ChannelImpl::ConnectivityState::kReady; });
  std::printf("CONNECTION_LOST=%d\n", lost ? 1 : 0);
  std::printf("STATE_BEFORE_CALL2=%s\n", StateName(ch->state()));
  std::printf("PHASE1_DONE=1\n");
  if (!WaitForStdinLine()) {
    ch->Shutdown();
    return 1;
  }
  auto t = Clock::now();
  const auto r2 = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  PrintResult("CALL2", r2);
  std::printf("CALL2_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CALL2_MESSAGE=%s\n", OneLine(r2.message).c_str());
  std::printf("PHASE2_DONE=1\n");
  if (!WaitForStdinLine()) {
    ch->Shutdown();
    return 1;
  }
  t = Clock::now();
  const auto r3 = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/true);
  PrintResult("CALL3", r3);
  std::printf("CALL3_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CALL3_MESSAGE=%s\n", OneLine(r3.message).c_str());
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// ResetConnectionBackoff while READY must not forget when the connection
// became READY: connect without a call (RequestConnect), reset the backoff,
// then the server GOAWAYs the never-used connection after its hold. Past
// --ready-stability-ms that is a lost stable connection (IDLE, the next
// fail-fast call reconnects); before it, a failed attempt (TRANSIENT_FAILURE).
int RunResetWhileReady(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  ch->RequestConnect();
  const bool ready =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kReady; });
  std::printf("READY=%d\n", ready ? 1 : 0);
  ch->ResetConnectionBackoff();
  std::this_thread::sleep_for(milliseconds(20));
  std::printf("STATE_AFTER_RESET=%s\n", StateName(ch->state()));
  const auto t_ready = Clock::now();
  const bool lost =
      PollUntil([&] { return ch->state() != ChannelImpl::ConnectivityState::kReady; });
  std::printf("CONNECTION_LOST=%d\n", lost ? 1 : 0);
  std::printf("LOST_AFTER_MS=%lld\n", static_cast<long long>(MsSince(t_ready)));
  std::printf("STATE_AFTER_LOSS=%s\n", StateName(ch->state()));
  const auto t = Clock::now();
  const auto r = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
  PrintResult("CALL1", r);
  std::printf("CALL1_ELAPSED_MS=%lld\n", static_cast<long long>(MsSince(t)));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// A healthy server that closes every connection --hold after SETTINGS
// (h2_test_server "flap_ready_drop"), longer than the anti-flap window.
// RequestConnect(), then --wait-ms idle: losing the unused READY connection
// must take the channel to IDLE (not TRANSIENT_FAILURE) and nothing may
// reconnect until a call needs it. Then --calls fail-fast calls, each
// --gap-ms after the previous one and once its connection is gone.
int RunReadyDropIdle(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  StateRecorder recorder(*ch);
  ch->RequestConnect();
  const bool ready =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kReady; });
  std::printf("READY=%d\n", ready ? 1 : 0);
  const auto t_ready = Clock::now();
  const bool lost =
      PollUntil([&] { return ch->state() != ChannelImpl::ConnectivityState::kReady; });
  std::printf("CONNECTION_LOST=%d\n", lost ? 1 : 0);
  std::printf("LOST_AFTER_MS=%lld\n", static_cast<long long>(MsSince(t_ready)));
  std::printf("STATE_AFTER_LOSS=%s\n", StateName(ch->state()));
  std::this_thread::sleep_for(milliseconds(a.wait_ms));
  std::printf("STATE_AFTER_IDLE_WAIT=%s\n", StateName(ch->state()));
  std::printf("CONNECT_ATTEMPTS_WHILE_IDLE=%llu\n",
              static_cast<unsigned long long>(ch->connect_attempts()));
  int ok = 0;
  std::string statuses;
  for (int i = 0; i < a.calls; ++i) {
    if (i > 0) {
      std::this_thread::sleep_for(milliseconds(a.gap_ms));
      PollUntil([&] { return ch->state() != ChannelImpl::ConnectivityState::kReady; });
    }
    const auto r = Unary(*ch, a.deadline_ms, /*wait_for_ready=*/false);
    if (r.code == StatusCode::kOk) ++ok;
    if (!statuses.empty()) statuses += ",";
    statuses += std::to_string(Code(r));
  }
  std::printf("CALLS=%d\n", a.calls);
  std::printf("OK_CALLS=%d\n", ok);
  std::printf("CALL_STATUSES=%s\n", statuses.c_str());
  PollUntil([&] { return ch->state() != ChannelImpl::ConnectivityState::kReady; });
  std::printf("STATE_AT_END=%s\n", StateName(ch->state()));
  recorder.Stop();
  std::printf("STATES=%s\n", recorder.Joined().c_str());
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

// The client idle clock restarts when a call is removed locally. With
// --idle-timeout-ms, RequestConnect(); once READY, start a call the server
// never answers ("stall_after_headers") and remove it --cancel-after-ms
// later: by TryCancel (idle_after_cancel) or by its own local deadline
// (idle_after_deadline). The idle close must come a full idle timeout after
// the removal, not one idle timeout after READY / the call's start.
int RunIdleAfterCallRemoval(const Args& a, bool by_deadline) {
  auto ch = MakeChannel(a, MakeOptions(a));
  ch->RequestConnect();
  const bool ready =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kReady; });
  std::printf("READY=%d\n", ready ? 1 : 0);
  const auto t_ready = Clock::now();
  auto h = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {},
                         DeadlineIn(by_deadline ? a.cancel_after_ms : 10000),
                         /*preallocated_id=*/0, /*prebound_completion=*/nullptr,
                         /*wait_for_ready=*/false);
  if (!by_deadline) {
    std::this_thread::sleep_until(t_ready + milliseconds(a.cancel_after_ms));
    ch->CancelCall(h.completion);
  }
  const auto& r = h.completion->Wait();
  const auto t_removed = Clock::now();
  std::printf("CALL_STATUS=%d\n", Code(r));
  std::printf("CALL_ORIGIN=%s\n", OriginName(r.origin));
  std::printf("REMOVED_AFTER_READY_MS=%lld\n", static_cast<long long>(MsSince(t_ready)));
  std::printf("STATE_AT_REMOVAL=%s\n", StateName(ch->state()));
  const bool went_idle =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kIdle; });
  std::printf("WENT_IDLE=%d\n", went_idle ? 1 : 0);
  std::printf("IDLE_AFTER_REMOVAL_MS=%lld\n", static_cast<long long>(MsSince(t_removed)));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

int RunIdleAfterCancel(const Args& a) { return RunIdleAfterCallRemoval(a, /*by_deadline=*/false); }

int RunIdleAfterDeadline(const Args& a) { return RunIdleAfterCallRemoval(a, /*by_deadline=*/true); }

// Every call that reaches submission is idle-clock activity, even one
// rejected there. With --idle-timeout-ms, RequestConnect(); --cancel-after-ms
// after READY, start a call whose per-call :authority the server certificate
// does not cover (rejected UNAUTHENTICATED at submission, never sent). The
// idle close must come a full idle timeout after that rejection.
int RunIdleAfterRejectedCall(const Args& a) {
  auto ch = MakeChannel(a, MakeOptions(a));
  ch->RequestConnect();
  const bool ready =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kReady; });
  std::printf("READY=%d\n", ready ? 1 : 0);
  const auto t_ready = Clock::now();
  std::this_thread::sleep_until(t_ready + milliseconds(a.cancel_after_ms));
  auto h = ch->StartCall(CallMode::kUnary, kGetFeature, PointBytes(), {}, DeadlineIn(a.deadline_ms),
                         /*preallocated_id=*/0, /*prebound_completion=*/nullptr,
                         /*wait_for_ready=*/false, "wrong-host.example");
  const auto& r = h.completion->Wait();
  const auto t_rejected = Clock::now();
  std::printf("CALL_STATUS=%d\n", Code(r));
  std::printf("CALL_ORIGIN=%s\n", OriginName(r.origin));
  std::printf("CALL_MESSAGE=%s\n", OneLine(r.message).c_str());
  std::printf("REJECTED_AFTER_READY_MS=%lld\n", static_cast<long long>(MsSince(t_ready)));
  std::printf("STATE_AT_REJECTION=%s\n", StateName(ch->state()));
  const bool went_idle =
      PollUntil([&] { return ch->state() == ChannelImpl::ConnectivityState::kIdle; });
  std::printf("WENT_IDLE=%d\n", went_idle ? 1 : 0);
  std::printf("IDLE_AFTER_REJECTION_MS=%lld\n", static_cast<long long>(MsSince(t_rejected)));
  std::printf("CONNECT_ATTEMPTS=%llu\n", static_cast<unsigned long long>(ch->connect_attempts()));
  ch->Shutdown();
  return 0;
}

bool ParseArgs(int argc, char** argv, Args* a) {
  for (int i = 1; i < argc; ++i) {
    const std::string flag = argv[i];
    if (i + 1 >= argc) {
      std::fprintf(stderr, "missing value for %s\n", flag.c_str());
      return false;
    }
    const char* v = argv[++i];
    if (flag == "--host") {
      a->host = v;
    } else if (flag == "--port") {
      a->port = static_cast<uint16_t>(std::atoi(v));
    } else if (flag == "--ca" || flag == "--ca-file") {
      a->ca = v;
    } else if (flag == "--mode") {
      a->mode = v;
    } else if (flag == "--initial-backoff-ms") {
      a->initial_backoff_ms = std::atoi(v);
    } else if (flag == "--max-backoff-ms") {
      a->max_backoff_ms = std::atoi(v);
    } else if (flag == "--multiplier") {
      a->multiplier = std::atof(v);
    } else if (flag == "--jitter") {
      a->jitter = std::atof(v);
    } else if (flag == "--connect-timeout-ms") {
      a->connect_timeout_ms = std::atoi(v);
    } else if (flag == "--ready-stability-ms") {
      a->ready_stability_ms = std::atoi(v);
    } else if (flag == "--keepalive-time-ms") {
      a->keepalive_time_ms = std::atoi(v);
    } else if (flag == "--keepalive-timeout-ms") {
      a->keepalive_timeout_ms = std::atoi(v);
    } else if (flag == "--goaway-drain-ms") {
      a->goaway_drain_ms = std::atoi(v);
    } else if (flag == "--shutdown-timeout-ms") {
      a->shutdown_timeout_ms = std::atoi(v);
    } else if (flag == "--deadline-ms") {
      a->deadline_ms = std::atoi(v);
    } else if (flag == "--wait-ms") {
      a->wait_ms = std::atoi(v);
    } else if (flag == "--cancel-after-ms") {
      a->cancel_after_ms = std::atoi(v);
    } else if (flag == "--addr-ports") {
      std::stringstream ss(v);
      std::string item;
      while (std::getline(ss, item, ',')) {
        if (!item.empty()) a->addr_ports.push_back(static_cast<uint16_t>(std::atoi(item.c_str())));
      }
    } else if (flag == "--payload-bytes") {
      a->payload_bytes = static_cast<size_t>(std::strtoull(v, nullptr, 10));
    } else if (flag == "--permit-without-calls") {
      a->permit_without_calls = std::atoi(v) != 0;
    } else if (flag == "--wait-for-ready") {
      a->wait_for_ready = std::atoi(v) != 0;
    } else if (flag == "--gap-ms") {
      a->gap_ms = std::atoi(v);
    } else if (flag == "--paths") {
      std::stringstream ss(v);
      std::string item;
      while (std::getline(ss, item, ',')) {
        if (!item.empty()) a->paths.push_back(item);
      }
    } else if (flag == "--post-wait-ms") {
      a->post_wait_ms = std::atoi(v);
    } else if (flag == "--idle-timeout-ms") {
      a->idle_timeout_ms = std::atoi(v);
    } else if (flag == "--calls") {
      a->calls = std::atoi(v);
    } else if (flag == "--request-bytes") {
      a->request_bytes = static_cast<size_t>(std::strtoull(v, nullptr, 10));
    } else {
      std::fprintf(stderr, "unknown flag: %s\n", flag.c_str());
      return false;
    }
  }
  return a->port != 0 && !a->mode.empty();
}

}  // namespace

int main(int argc, char** argv) {
  std::setvbuf(stdout, nullptr, _IOLBF, 0);
  Args a;
  if (!ParseArgs(argc, argv, &a)) {
    std::fprintf(stderr, "usage: %s --host H --port P --ca CERT --mode MODE [...]\n", argv[0]);
    return 2;
  }

  using Runner = int (*)(const Args&);
  const std::pair<const char*, Runner> kModes[] = {
      {"reconnect_after_drop", RunReconnectAfterDrop},
      {"reconnect_after_restart", RunReconnectAfterRestart},
      {"wait_for_ready_matrix", RunWaitForReadyMatrix},
      {"wait_for_ready_late_server", RunWaitForReadyLateServer},
      {"shim_wait_for_ready_reconnect", RunShimWaitForReadyReconnect},
      {"backoff_observe", RunBackoffObserve},
      {"goaway_split_drain", RunGoawaySplitDrain},
      {"goaway_drain_timeout", RunGoawayDrainTimeout},
      {"keepalive_idle_reconnect", RunKeepaliveIdleReconnect},
      {"keepalive_too_many_pings", RunKeepaliveTooManyPings},
      {"cancel_origin_check", RunCancelOriginCheck},
      {"precancel_local_origin", RunPrecancelLocalOrigin},
      {"tls_addr_fallback", RunTlsAddrFallback},
      {"shutdown_active_and_outliving_reader", RunShutdownActiveAndOutlivingReader},
      {"shutdown_blackhole", RunShutdownBlackhole},
      {"shutdown_large_outbound", RunShutdownLargeOutbound},
      {"shutdown_hung_dns", RunShutdownHungDns},
      {"shutdown_graceful_goaway", RunShutdownGracefulGoaway},
      {"call_loop", RunCallLoop},
      {"unary_paths", RunUnaryPaths},
      {"multi_addr_prefers_last", RunMultiAddrPrefersLast},
      {"multi_addr_once", RunMultiAddrOnce},
      {"sticky_tf", RunStickyTransientFailure},
      {"reset_backoff", RunResetBackoff},
      {"idle_timeout", RunIdleTimeout},
      {"preferred_needs_settings", RunPreferredNeedsSettings},
      {"reset_while_ready", RunResetWhileReady},
      {"ready_drop_idle", RunReadyDropIdle},
      {"idle_after_cancel", RunIdleAfterCancel},
      {"idle_after_deadline", RunIdleAfterDeadline},
      {"idle_after_rejected_call", RunIdleAfterRejectedCall},
  };
  for (const auto& m : kModes) {
    if (a.mode == m.first) {
      const int rc = m.second(a);
      if (rc == 0) std::printf("DONE=1\n");
      return rc;
    }
  }
  std::fprintf(stderr, "unknown mode: %s\n", a.mode.c_str());
  return 2;
}
