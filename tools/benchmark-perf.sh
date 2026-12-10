#!/usr/bin/env bash
# Head-to-head runtime performance benchmark: egrpc vs upstream gRPC C++
# (v1.85.4 when using egrpc-lab/_deps/grpc-install, or any --upstream-prefix).
#
# Builds:
#   - One native C++ TLS TestService server (against upstream gRPC C++),
#   - One library-agnostic C++ benchmark client compiled identically (-O3)
#     against BOTH egrpc (static libegrpc.a) and upstream gRPC C++, using the
#     EXACT SAME protoc-generated stubs and protobuf-lite runtime.
#
# Scenarios (all over TLS on 127.0.0.1):
#   cold-start    Fresh channel + TLS handshake + first 64 B unary RPC
#   unary-c1      Sequential unary (64 B req + 64 B resp, 1 thread)
#   unary-c8      Concurrent unary (64 B req + 64 B resp, 8 threads, 1 channel)
#   unary-large   Large-payload unary (1 MiB req + 1 MiB resp, 1 thread)
#   stream-small  High-rate server streaming (50k x 64 B messages)
#   stream-bulk   Bulk server streaming (4096 x 64 KiB = 256 MiB)
#
# Usage:
#   tools/benchmark-perf.sh [options]
#
# Options:
#   --runs N                Repetitions per scenario (median reported; default: 3)
#   --quick                 ~4x smaller workloads for rapid edit/measure iteration
#   --scenario LIST         Comma-separated subset of scenarios (default: all)
#   --only IMPL             Run only: egrpc | upstream | both (default: both)
#   --upstream-prefix DIR   CMake prefix containing upstream gRPC + protobuf
#                           (default: auto-detect ../egrpc-lab/_deps/grpc-install)
#   --build-dir DIR         Persistent build cache dir so upstream binaries are
#                           only compiled once (default: /tmp/opencode/egrpc-perf-build)
#   --clean                 Wipe --build-dir before building
#   --json PATH             Write raw per-run & median JSON metrics to PATH
#   --keep-tmp              Keep temp certs/logs dir on exit
#   -h, --help              Show this help
set -euo pipefail
shopt -s inherit_errexit

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNS=3
QUICK=0
SCENARIOS_CSV="cold-start,unary-c1,unary-c8,unary-large,stream-small,stream-bulk"
ONLY="both"
UPSTREAM_PREFIX=""
BUILD_DIR="/tmp/opencode/egrpc-perf-build"
CLEAN=0
JSON_OUT=""
KEEP_TMP=0
JOBS="${JOBS:-$(nproc)}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --runs)
      RUNS="$2"; shift ;;
    --quick)
      QUICK=1 ;;
    --scenario)
      SCENARIOS_CSV="$2"; shift ;;
    --only)
      ONLY="$2"; shift ;;
    --upstream-prefix)
      UPSTREAM_PREFIX="$2"; shift ;;
    --build-dir)
      BUILD_DIR="$2"; shift ;;
    --clean)
      CLEAN=1 ;;
    --json)
      JSON_OUT="$2"; shift ;;
    --keep-tmp)
      KEEP_TMP=1 ;;
    -h|--help)
      sed -n '2,33p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2 ;;
  esac
  shift
done

if [[ "$ONLY" != "both" && "$ONLY" != "egrpc" && "$ONLY" != "upstream" ]]; then
  echo "--only must be egrpc, upstream, or both" >&2
  exit 2
fi

if [[ -z "$UPSTREAM_PREFIX" ]]; then
  for cand in "$REPO_ROOT/../egrpc-lab/_deps/grpc-install" "/usr/local"; do
    if [[ -d "$cand/lib/cmake/grpc" && -x "$cand/bin/grpc_cpp_plugin" ]]; then
      UPSTREAM_PREFIX="$(cd "$cand" && pwd)"
      break
    fi
  done
fi
if [[ -z "$UPSTREAM_PREFIX" || ! -d "$UPSTREAM_PREFIX/lib/cmake/grpc" ]]; then
  echo "could not find upstream gRPC CMake install; pass --upstream-prefix DIR" >&2
  exit 1
fi

# Enforce pinned gRPC version (CLAUDE.md: v1.85.4) so stubs are never
# regenerated with an unpinned plugin version.
UPSTREAM_VER="$(awk -F'[() ]+' '/PACKAGE_VERSION / { gsub(/"/, "", $3); print $3; exit }' \
  "$UPSTREAM_PREFIX/lib/cmake/grpc/gRPCConfigVersion.cmake" 2>/dev/null || echo unknown)"
PINNED_GRPC_VER="1.85.4"
if [[ "$UPSTREAM_VER" != "$PINNED_GRPC_VER" ]]; then
  echo "unsupported upstream gRPC version '$UPSTREAM_VER' in $UPSTREAM_PREFIX (pinned: $PINNED_GRPC_VER)" >&2
  exit 1
fi

PINNED_PROTOC="$REPO_ROOT/tools/bin/protoc"
PINNED_PLUGIN="$REPO_ROOT/tools/bin/grpc_cpp_plugin"
if [[ ! -x "$PINNED_PROTOC" || ! -x "$PINNED_PLUGIN" ]]; then
  echo "pinned codegen tools not found in $REPO_ROOT/tools/bin/; run tools/pin-codegen.sh first" >&2
  exit 1
fi

log() { echo "[perf] $*" >&2; }

mkdir -p /tmp/opencode
if [[ "$CLEAN" -eq 1 ]]; then
  rm -rf "$BUILD_DIR"
fi
mkdir -p "$BUILD_DIR"

RUN_TMP="$(mktemp -d /tmp/opencode/egrpc-perf-run.XXXXXX)"
SERVER_PID=""
cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  if [[ "$KEEP_TMP" -eq 1 ]]; then
    log "keeping temp dir: $RUN_TMP"
  else
    rm -rf "$RUN_TMP"
  fi
}
trap cleanup EXIT

# Helper: write file only if contents changed so CMake doesn't unnecessarily recompile.
write_if_changed() {
  local dst="$1"
  local tmp="$RUN_TMP/stage.$(basename "$dst")"
  cat >"$tmp"
  mkdir -p "$(dirname "$dst")"
  if [[ ! -f "$dst" ]] || ! cmp -s "$tmp" "$dst"; then
    cp "$tmp" "$dst"
  fi
}

# ------------------------------------------------------ write benchmark sources ---
SRC_DIR="$BUILD_DIR/src"

write_if_changed "$SRC_DIR/perf_server.cc" <<'EOF'
// Native C++ upstream gRPC TLS TestService server for head-to-head benchmarks.
// Pre-allocates response payloads by size so server allocations never bottleneck
// client measurements.
#include <grpcpp/grpcpp.h>
#include <grpcpp/security/server_credentials.h>

#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>

#include "src/proto/grpc/testing/test.grpc.pb.h"

namespace {

std::atomic<bool> g_stop{false};
void OnSignal(int) { g_stop.store(true); }

std::string ReadFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    std::cerr << "perf_server: cannot read " << path << "\n";
    std::exit(2);
  }
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

class PayloadCache {
 public:
  const std::string& Get(size_t size) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = cache_.find(size);
    if (it != cache_.end()) return *it->second;
    auto s = std::make_unique<std::string>(size, 'a');
    const std::string& ref = *s;
    cache_.emplace(size, std::move(s));
    return ref;
  }

 private:
  std::mutex mu_;
  std::unordered_map<size_t, std::unique_ptr<std::string>> cache_;
};

class BenchService final : public grpc::testing::TestService::Service {
 public:
  grpc::Status UnaryCall(grpc::ServerContext* /*ctx*/,
                         const grpc::testing::SimpleRequest* req,
                         grpc::testing::SimpleResponse* resp) override {
    const int32_t sz = req->response_size();
    if (sz > 0) {
      resp->mutable_payload()->set_body(cache_.Get(static_cast<size_t>(sz)));
    }
    return grpc::Status::OK;
  }

  grpc::Status StreamingOutputCall(
      grpc::ServerContext* ctx,
      const grpc::testing::StreamingOutputCallRequest* req,
      grpc::ServerWriter<grpc::testing::StreamingOutputCallResponse>* writer) override {
    const std::string& body = req->payload().body();
    if (req->response_parameters_size() == 1 && body.rfind("repeat:", 0) == 0) {
      const long count = std::strtol(body.c_str() + 7, nullptr, 10);
      const int32_t sz = req->response_parameters(0).size();
      grpc::testing::StreamingOutputCallResponse resp;
      if (sz > 0) {
        resp.mutable_payload()->set_body(cache_.Get(static_cast<size_t>(sz)));
      }
      for (long i = 0; i < count; ++i) {
        if (ctx->IsCancelled()) return grpc::Status::CANCELLED;
        if (!writer->Write(resp)) return grpc::Status::CANCELLED;
      }
      return grpc::Status::OK;
    }

    grpc::testing::StreamingOutputCallResponse resp;
    for (int i = 0; i < req->response_parameters_size(); ++i) {
      if (ctx->IsCancelled()) return grpc::Status::CANCELLED;
      const int32_t sz = req->response_parameters(i).size();
      if (sz > 0) {
        resp.mutable_payload()->set_body(cache_.Get(static_cast<size_t>(sz)));
      } else {
        resp.clear_payload();
      }
      if (!writer->Write(resp)) return grpc::Status::CANCELLED;
    }
    return grpc::Status::OK;
  }

 private:
  PayloadCache cache_;
};

}  // namespace

int main(int argc, char** argv) {
  int port = 0;
  std::string cert;
  std::string key;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (i + 1 >= argc) return 2;
    if (a == "--port") port = std::atoi(argv[++i]);
    else if (a == "--cert") cert = argv[++i];
    else if (a == "--key") key = argv[++i];
    else return 2;
  }
  if (cert.empty() || key.empty()) return 2;

  grpc::SslServerCredentialsOptions ssl_opts;
  ssl_opts.pem_key_cert_pairs.push_back({ReadFile(key), ReadFile(cert)});

  BenchService service;
  grpc::ServerBuilder builder;
  int selected_port = 0;
  builder.AddListeningPort("127.0.0.1:" + std::to_string(port),
                           grpc::SslServerCredentials(ssl_opts), &selected_port);
  builder.SetMaxReceiveMessageSize(16 * 1024 * 1024);
  builder.SetMaxSendMessageSize(16 * 1024 * 1024);
  builder.AddChannelArgument(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
  builder.AddChannelArgument(GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS, 100);
  builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PING_STRIKES, 0);
  builder.RegisterService(&service);

  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  if (!server || selected_port == 0) {
    std::cerr << "perf_server: failed to bind\n";
    return 1;
  }

  std::signal(SIGTERM, OnSignal);
  std::signal(SIGINT, OnSignal);

  std::printf("READY %d\n", selected_port);
  std::fflush(stdout);

  while (!g_stop.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();
  return 0;
}
EOF

write_if_changed "$SRC_DIR/perf_client.cc" <<'EOF'
// Library-agnostic head-to-head performance benchmark client.
// Compiles identically against egrpc (BENCH_IMPL_EGRPC) and upstream gRPC C++.
#include <grpcpp/grpcpp.h>

#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "src/proto/grpc/testing/test.grpc.pb.h"

namespace {

using Clock = std::chrono::steady_clock;
using grpc::testing::SimpleRequest;
using grpc::testing::SimpleResponse;
using grpc::testing::StreamingOutputCallRequest;
using grpc::testing::StreamingOutputCallResponse;
using grpc::testing::TestService;

#ifdef BENCH_IMPL_EGRPC
constexpr const char* kImpl = "egrpc";
#else
constexpr const char* kImpl = "upstream";
#endif

struct CpuSample {
  double user_ms = 0.0;
  double sys_ms = 0.0;
};

CpuSample CpuNow() {
  rusage ru{};
  getrusage(RUSAGE_SELF, &ru);
  return {
      ru.ru_utime.tv_sec * 1000.0 + ru.ru_utime.tv_usec / 1000.0,
      ru.ru_stime.tv_sec * 1000.0 + ru.ru_stime.tv_usec / 1000.0,
  };
}

long ProcStatusVal(const char* key) {
  std::ifstream in("/proc/self/status");
  std::string line;
  const size_t n = std::strlen(key);
  while (std::getline(in, line)) {
    if (line.compare(0, n, key) == 0) {
      return std::strtol(line.c_str() + n, nullptr, 10);
    }
  }
  return -1;
}

long TotalCtxSwitches() {
  // Cumulative process-wide voluntary + involuntary context switches,
  // including worker and EventThread threads that have already exited/joined.
  rusage ru{};
  getrusage(RUSAGE_SELF, &ru);
  return ru.ru_nvcsw + ru.ru_nivcsw;
}

std::string ReadFile(const std::string& p) {
  std::ifstream in(p, std::ios::binary);
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

long Pct(const std::vector<long>& sorted, double p) {
  if (sorted.empty()) return 0;
  const size_t idx = static_cast<size_t>(p / 100.0 * (sorted.size() - 1) + 0.5);
  return sorted[std::min(idx, sorted.size() - 1)];
}

std::shared_ptr<grpc::Channel> MakeChannel(const std::string& target, const std::string& ca_pem) {
  grpc::SslCredentialsOptions ssl;
  ssl.pem_root_certs = ca_pem;
  grpc::ChannelArguments args;
  args.SetMaxReceiveMessageSize(16 * 1024 * 1024);
  args.SetMaxSendMessageSize(16 * 1024 * 1024);
  return grpc::CreateCustomChannel(target, grpc::SslCredentials(ssl), args);
}

int RunColdStart(const std::string& target, const std::string& ca_pem, long iters, long payload_b) {
  SimpleRequest req;
  req.set_response_size(static_cast<int32_t>(payload_b));
  req.mutable_payload()->set_body(std::string(static_cast<size_t>(payload_b), 'q'));

  // 2 warmup cycles so OpenSSL one-time global init is excluded.
  for (int w = 0; w < 2; ++w) {
    auto ch = MakeChannel(target, ca_pem);
    auto stub = TestService::NewStub(ch);
    SimpleResponse resp;
    grpc::ClientContext ctx;
    if (!stub->UnaryCall(&ctx, req, &resp).ok()) return 1;
  }

  std::vector<long> lats;
  lats.reserve(static_cast<size_t>(iters));
  const CpuSample c0 = CpuNow();
  const long cs0 = TotalCtxSwitches();
  const auto t0 = Clock::now();
  long errors = 0;

  for (long i = 0; i < iters; ++i) {
    const auto s0 = Clock::now();
    auto ch = MakeChannel(target, ca_pem);
    auto stub = TestService::NewStub(ch);
    SimpleResponse resp;
    grpc::ClientContext ctx;
    if (!stub->UnaryCall(&ctx, req, &resp).ok()) ++errors;
    const long us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - s0).count();
    lats.push_back(us);
  }

  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  const CpuSample c1 = CpuNow();
  const long cs1 = TotalCtxSwitches();
  std::sort(lats.begin(), lats.end());
  const double cpu_ms = (c1.user_ms - c0.user_ms) + (c1.sys_ms - c0.sys_ms);

  std::printf(
      "{\"impl\":\"%s\",\"scenario\":\"cold-start\",\"ops\":%ld,\"errors\":%ld,"
      "\"secs\":%.6f,\"ops_per_s\":%.2f,\"mb_per_s\":0.0,"
      "\"p50_us\":%ld,\"p95_us\":%ld,\"p99_us\":%ld,\"p999_us\":%ld,"
      "\"cpu_user_ms\":%.3f,\"cpu_sys_ms\":%.3f,\"cpu_us_per_op\":%.3f,"
      "\"ctx_switches\":%ld,\"threads_peak\":%ld,\"vmhwm_kb\":%ld,\"vmrss_kb\":%ld}\n",
      kImpl, iters, errors, secs, iters / secs, Pct(lats, 50), Pct(lats, 95), Pct(lats, 99),
      Pct(lats, 99.9), c1.user_ms - c0.user_ms, c1.sys_ms - c0.sys_ms,
      cpu_ms * 1000.0 / std::max<long>(1, iters), cs1 - cs0, ProcStatusVal("Threads:"),
      ProcStatusVal("VmHWM:"), ProcStatusVal("VmRSS:"));
  return errors ? 1 : 0;
}

int RunUnary(const std::string& scenario, const std::string& target, const std::string& ca_pem,
             long calls, long threads, long warmup, long req_bytes, long resp_bytes) {
  auto ch = MakeChannel(target, ca_pem);
  auto stub = TestService::NewStub(ch);

  SimpleRequest req;
  req.set_response_size(static_cast<int32_t>(resp_bytes));
  if (req_bytes > 0) {
    req.mutable_payload()->set_body(std::string(static_cast<size_t>(req_bytes), 'q'));
  }

  for (long i = 0; i < warmup; ++i) {
    SimpleResponse resp;
    grpc::ClientContext ctx;
    grpc::Status st = stub->UnaryCall(&ctx, req, &resp);
    if (!st.ok()) {
      std::fprintf(stderr, "%s warmup failed: %d %s\n", kImpl, static_cast<int>(st.error_code()),
                   st.error_message().c_str());
      return 1;
    }
  }

  std::vector<std::vector<long>> per_thread_lats(static_cast<size_t>(threads));
  std::atomic<long> errors{0};
  std::atomic<long> threads_peak{ProcStatusVal("Threads:")};

  const CpuSample c0 = CpuNow();
  const long cs0 = TotalCtxSwitches();
  const auto t0 = Clock::now();

  std::vector<std::thread> workers;
  workers.reserve(static_cast<size_t>(threads));
  for (long tid = 0; tid < threads; ++tid) {
    workers.emplace_back([&, tid] {
      const long n = calls / threads + (tid < (calls % threads) ? 1 : 0);
      auto& out = per_thread_lats[static_cast<size_t>(tid)];
      out.reserve(static_cast<size_t>(n));
      SimpleResponse resp;
      for (long i = 0; i < n; ++i) {
        grpc::ClientContext ctx;
        const auto s0 = Clock::now();
        grpc::Status st = stub->UnaryCall(&ctx, req, &resp);
        const long us =
            std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - s0).count();
        if (!st.ok() || static_cast<long>(resp.payload().body().size()) != resp_bytes) {
          errors.fetch_add(1, std::memory_order_relaxed);
        }
        out.push_back(us);
      }
      const long cur = ProcStatusVal("Threads:");
      long prev = threads_peak.load(std::memory_order_relaxed);
      while (cur > prev && !threads_peak.compare_exchange_weak(prev, cur)) {}
    });
  }
  for (auto& w : workers) w.join();

  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  const CpuSample c1 = CpuNow();
  const long cs1 = TotalCtxSwitches();

  std::vector<long> all;
  all.reserve(static_cast<size_t>(calls));
  for (const auto& v : per_thread_lats) all.insert(all.end(), v.begin(), v.end());
  std::sort(all.begin(), all.end());

  const double cpu_ms = (c1.user_ms - c0.user_ms) + (c1.sys_ms - c0.sys_ms);
  const double total_bytes = static_cast<double>(calls) * static_cast<double>(req_bytes + resp_bytes);

  std::printf(
      "{\"impl\":\"%s\",\"scenario\":\"%s\",\"ops\":%ld,\"errors\":%ld,"
      "\"secs\":%.6f,\"ops_per_s\":%.2f,\"mb_per_s\":%.2f,"
      "\"p50_us\":%ld,\"p95_us\":%ld,\"p99_us\":%ld,\"p999_us\":%ld,"
      "\"cpu_user_ms\":%.3f,\"cpu_sys_ms\":%.3f,\"cpu_us_per_op\":%.3f,"
      "\"ctx_switches\":%ld,\"threads_peak\":%ld,\"vmhwm_kb\":%ld,\"vmrss_kb\":%ld}\n",
      kImpl, scenario.c_str(), calls, errors.load(), secs, calls / secs,
      total_bytes / secs / 1e6, Pct(all, 50), Pct(all, 95), Pct(all, 99), Pct(all, 99.9),
      c1.user_ms - c0.user_ms, c1.sys_ms - c0.sys_ms,
      cpu_ms * 1000.0 / std::max<long>(1, calls), cs1 - cs0, threads_peak.load(),
      ProcStatusVal("VmHWM:"), ProcStatusVal("VmRSS:"));
  return errors.load() ? 1 : 0;
}

int RunStream(const std::string& scenario, const std::string& target, const std::string& ca_pem,
              long messages, long payload_bytes) {
  auto ch = MakeChannel(target, ca_pem);
  auto stub = TestService::NewStub(ch);

  // Establish connection outside the measured window.
  {
    SimpleRequest req;
    req.set_response_size(16);
    SimpleResponse resp;
    grpc::ClientContext ctx;
    if (!stub->UnaryCall(&ctx, req, &resp).ok()) return 1;
  }

  StreamingOutputCallRequest req;
  req.add_response_parameters()->set_size(static_cast<int32_t>(payload_bytes));
  req.mutable_payload()->set_body("repeat:" + std::to_string(messages));

  const CpuSample c0 = CpuNow();
  const long cs0 = TotalCtxSwitches();
  const auto t0 = Clock::now();

  grpc::ClientContext ctx;
  auto reader = stub->StreamingOutputCall(&ctx, req);
  StreamingOutputCallResponse resp;
  long received = 0;
  long long total_bytes = 0;
  while (reader->Read(&resp)) {
    ++received;
    total_bytes += static_cast<long long>(resp.payload().body().size());
  }
  const grpc::Status st = reader->Finish();

  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  const CpuSample c1 = CpuNow();
  const long cs1 = TotalCtxSwitches();
  const double cpu_ms = (c1.user_ms - c0.user_ms) + (c1.sys_ms - c0.sys_ms);
  const long errors = (st.ok() && received == messages) ? 0 : 1;
  if (errors) {
    std::fprintf(stderr, "%s %s failed: status=%d (%s) received=%ld expected=%ld\n", kImpl,
                 scenario.c_str(), static_cast<int>(st.error_code()), st.error_message().c_str(),
                 received, messages);
  }

  std::printf(
      "{\"impl\":\"%s\",\"scenario\":\"%s\",\"ops\":%ld,\"errors\":%ld,"
      "\"secs\":%.6f,\"ops_per_s\":%.2f,\"mb_per_s\":%.2f,"
      "\"p50_us\":0,\"p95_us\":0,\"p99_us\":0,\"p999_us\":0,"
      "\"cpu_user_ms\":%.3f,\"cpu_sys_ms\":%.3f,\"cpu_us_per_op\":%.3f,"
      "\"ctx_switches\":%ld,\"threads_peak\":%ld,\"vmhwm_kb\":%ld,\"vmrss_kb\":%ld}\n",
      kImpl, scenario.c_str(), received, errors, secs, received / secs,
      static_cast<double>(total_bytes) / secs / 1e6, c1.user_ms - c0.user_ms,
      c1.sys_ms - c0.sys_ms, cpu_ms * 1000.0 / std::max<long>(1, received), cs1 - cs0,
      ProcStatusVal("Threads:"), ProcStatusVal("VmHWM:"), ProcStatusVal("VmRSS:"));
  return errors ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
  std::string target, ca, scenario;
  long calls = 10000, threads = 1, warmup = 300, req_bytes = 64, resp_bytes = 64;
  long messages = 50000, iters = 50;

  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (i + 1 >= argc) return 2;
    if (a == "--target") target = argv[++i];
    else if (a == "--ca") ca = argv[++i];
    else if (a == "--scenario") scenario = argv[++i];
    else if (a == "--calls") calls = std::strtol(argv[++i], nullptr, 10);
    else if (a == "--threads") threads = std::strtol(argv[++i], nullptr, 10);
    else if (a == "--warmup") warmup = std::strtol(argv[++i], nullptr, 10);
    else if (a == "--req-bytes") req_bytes = std::strtol(argv[++i], nullptr, 10);
    else if (a == "--resp-bytes") resp_bytes = std::strtol(argv[++i], nullptr, 10);
    else if (a == "--messages") messages = std::strtol(argv[++i], nullptr, 10);
    else if (a == "--iters") iters = std::strtol(argv[++i], nullptr, 10);
    else return 2;
  }
  if (target.empty() || ca.empty() || scenario.empty()) return 2;
  const std::string ca_pem = ReadFile(ca);
  if (ca_pem.empty()) return 2;

  if (scenario == "cold-start") return RunColdStart(target, ca_pem, iters, resp_bytes);
  if (scenario == "unary-c1" || scenario == "unary-c8" || scenario == "unary-large") {
    return RunUnary(scenario, target, ca_pem, calls, threads, warmup, req_bytes, resp_bytes);
  }
  if (scenario == "stream-small" || scenario == "stream-bulk") {
    return RunStream(scenario, target, ca_pem, messages, resp_bytes);
  }
  std::fprintf(stderr, "unknown scenario: %s\n", scenario.c_str());
  return 2;
}
EOF

# CMake project for upstream server + upstream client (cached in BUILD_DIR/upstream-build).
write_if_changed "$SRC_DIR/upstream/CMakeLists.txt" <<'EOF'
cmake_minimum_required(VERSION 3.16)
project(egrpc_perf_upstream CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)

set(PROTO_ROOT "${EGRPC_REPO}/tests/interop/proto")
set(GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/gen")
file(MAKE_DIRECTORY "${GEN_DIR}")

set(PROTO_FILES
  "${PROTO_ROOT}/src/proto/grpc/testing/empty.proto"
  "${PROTO_ROOT}/src/proto/grpc/testing/messages.proto"
  "${PROTO_ROOT}/src/proto/grpc/testing/test.proto"
)
set(GEN_PB_SRCS
  "${GEN_DIR}/src/proto/grpc/testing/empty.pb.cc"
  "${GEN_DIR}/src/proto/grpc/testing/messages.pb.cc"
  "${GEN_DIR}/src/proto/grpc/testing/test.pb.cc"
)
set(GEN_GRPC_SRCS
  "${GEN_DIR}/src/proto/grpc/testing/test.grpc.pb.cc"
)

add_custom_command(
  OUTPUT ${GEN_PB_SRCS} ${GEN_GRPC_SRCS}
  COMMAND "${BENCH_PROTOC}"
          -I "${PROTO_ROOT}"
          --cpp_out="${GEN_DIR}"
          --grpc_out="${GEN_DIR}"
          --plugin=protoc-gen-grpc="${BENCH_GRPC_PLUGIN}"
          ${PROTO_FILES}
  DEPENDS ${PROTO_FILES}
)

add_library(bench_proto STATIC ${GEN_PB_SRCS} ${GEN_GRPC_SRCS})
target_include_directories(bench_proto PUBLIC "${GEN_DIR}")
target_compile_options(bench_proto PRIVATE -w)
target_link_libraries(bench_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf-lite)

add_executable(perf_server "${BENCH_SRC_DIR}/perf_server.cc")
target_link_libraries(perf_server PRIVATE bench_proto gRPC::grpc++ Threads::Threads)
target_compile_options(perf_server PRIVATE -O3 -DNDEBUG -Wall -Wextra)

add_executable(perf_client_upstream "${BENCH_SRC_DIR}/perf_client.cc")
target_link_libraries(perf_client_upstream PRIVATE bench_proto gRPC::grpc++ Threads::Threads)
target_compile_options(perf_client_upstream PRIVATE -O3 -DNDEBUG -Wall -Wextra)
EOF

# CMake project for egrpc client using the EXACT SAME generated stubs + protobuf-lite
# from UPSTREAM_PREFIX so protobuf serialization is 100% identical on both sides.
write_if_changed "$SRC_DIR/egrpc/CMakeLists.txt" <<'EOF'
cmake_minimum_required(VERSION 3.16)
project(egrpc_perf_egrpc CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED)
find_package(Protobuf CONFIG REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(TRANSPORT_DEPS REQUIRED IMPORTED_TARGET libnghttp2 openssl)

set(GEN_DIR "${UPSTREAM_GEN_DIR}")
set(GEN_SRCS
  "${GEN_DIR}/src/proto/grpc/testing/empty.pb.cc"
  "${GEN_DIR}/src/proto/grpc/testing/messages.pb.cc"
  "${GEN_DIR}/src/proto/grpc/testing/test.pb.cc"
  "${GEN_DIR}/src/proto/grpc/testing/test.grpc.pb.cc"
)
set_source_files_properties(${GEN_SRCS} PROPERTIES COMPILE_OPTIONS "-w")

add_executable(perf_client_egrpc "${BENCH_SRC_DIR}/perf_client.cc" ${GEN_SRCS})
target_compile_definitions(perf_client_egrpc PRIVATE BENCH_IMPL_EGRPC)
target_include_directories(perf_client_egrpc PRIVATE
  "${EGRPC_PREFIX}/include"
  "${GEN_DIR}"
)
target_compile_options(perf_client_egrpc PRIVATE -O3 -DNDEBUG -Wall -Wextra)
target_link_libraries(perf_client_egrpc PRIVATE
  "${EGRPC_LIB_A}"
  protobuf::libprotobuf-lite
  PkgConfig::TRANSPORT_DEPS
  Threads::Threads
)
EOF

# ------------------------------------------------------- build server & clients ---
log "building upstream perf_server & perf_client_upstream (cached in $BUILD_DIR/upstream-build) ..."
cmake -S "$SRC_DIR/upstream" -B "$BUILD_DIR/upstream-build" \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH="$UPSTREAM_PREFIX" \
  -DEGRPC_REPO="$REPO_ROOT" \
  -DBENCH_SRC_DIR="$SRC_DIR" \
  -DBENCH_PROTOC="$PINNED_PROTOC" \
  -DBENCH_GRPC_PLUGIN="$PINNED_PLUGIN" >"$RUN_TMP/upstream-cmake.log" 2>&1
cmake --build "$BUILD_DIR/upstream-build" -j "$JOBS" >"$RUN_TMP/upstream-build.log" 2>&1

SERVER_BIN="$BUILD_DIR/upstream-build/perf_server"
UPSTREAM_CLIENT="$BUILD_DIR/upstream-build/perf_client_upstream"
UPSTREAM_GEN_DIR="$BUILD_DIR/upstream-build/gen"

if [[ "$ONLY" != "upstream" ]]; then
  log "building egrpc (Release) ..."
  cmake -S "$REPO_ROOT" -B "$BUILD_DIR/egrpc-lib-build" \
    -DCMAKE_BUILD_TYPE=Release \
    -DEGRPC_BUILD_TESTS=OFF -DEGRPC_BUILD_EXAMPLES=OFF \
    -DCMAKE_INSTALL_PREFIX="$BUILD_DIR/egrpc-prefix" >"$RUN_TMP/egrpc-cmake.log" 2>&1
  cmake --build "$BUILD_DIR/egrpc-lib-build" -j "$JOBS" >"$RUN_TMP/egrpc-build.log" 2>&1
  cmake --install "$BUILD_DIR/egrpc-lib-build" >"$RUN_TMP/egrpc-install.log" 2>&1

  EGRPC_LIB_A="$(find "$BUILD_DIR/egrpc-prefix" -name libegrpc.a | head -n1)"
  log "building perf_client_egrpc (same generated stubs + protobuf-lite as upstream) ..."
  cmake -S "$SRC_DIR/egrpc" -B "$BUILD_DIR/egrpc-client-build" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH="$UPSTREAM_PREFIX" \
    -DEGRPC_PREFIX="$BUILD_DIR/egrpc-prefix" \
    -DEGRPC_LIB_A="$EGRPC_LIB_A" \
    -DUPSTREAM_GEN_DIR="$UPSTREAM_GEN_DIR" \
    -DBENCH_SRC_DIR="$SRC_DIR" >"$RUN_TMP/egrpc-client-cmake.log" 2>&1
  cmake --build "$BUILD_DIR/egrpc-client-build" -j "$JOBS" >"$RUN_TMP/egrpc-client-build.log" 2>&1
fi
EGRPC_CLIENT="$BUILD_DIR/egrpc-client-build/perf_client_egrpc"

# ------------------------------------------------------- start C++ TLS server ---
log "generating ephemeral TLS certificate and starting C++ perf_server ..."
openssl req -x509 -newkey rsa:2048 -keyout "$RUN_TMP/server.key" -out "$RUN_TMP/server.pem" \
  -days 2 -nodes -subj /CN=localhost \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" >/dev/null 2>&1

SERVER_OUT="$RUN_TMP/server.out"
"$SERVER_BIN" --port 0 --cert "$RUN_TMP/server.pem" --key "$RUN_TMP/server.key" \
  >"$SERVER_OUT" 2>"$RUN_TMP/server.err" &
SERVER_PID=$!

PORT=""
for _ in $(seq 1 200); do
  if [[ -s "$SERVER_OUT" ]] && grep -q '^READY ' "$SERVER_OUT"; then
    PORT="$(awk '/^READY / { print $2; exit }' "$SERVER_OUT")"
    break
  fi
  kill -0 "$SERVER_PID" 2>/dev/null || {
    cat "$RUN_TMP/server.err" >&2
    exit 1
  }
  sleep 0.02
done
[[ -n "$PORT" ]] || { echo "perf_server did not become ready" >&2; exit 1; }
TARGET="127.0.0.1:$PORT"
log "perf_server listening on $TARGET"

# ------------------------------------------------------------- run scenarios ---
RAW_JSONL="$RUN_TMP/raw.jsonl"
: >"$RAW_JSONL"

IFS=',' read -r -a SCENARIOS <<<"$SCENARIOS_CSV"
IMPLS=()
[[ "$ONLY" == "both" || "$ONLY" == "egrpc" ]] && IMPLS+=(egrpc)
[[ "$ONLY" == "both" || "$ONLY" == "upstream" ]] && IMPLS+=(upstream)

scenario_args() {
  local sc="$1"
  if [[ "$QUICK" -eq 1 ]]; then
    case "$sc" in
      cold-start)   echo "--iters 15 --resp-bytes 64" ;;
      unary-c1)     echo "--calls 2500 --threads 1 --warmup 200 --req-bytes 64 --resp-bytes 64" ;;
      unary-c8)     echo "--calls 10000 --threads 8 --warmup 200 --req-bytes 64 --resp-bytes 64" ;;
      unary-large)  echo "--calls 150 --threads 1 --warmup 10 --req-bytes 1048576 --resp-bytes 1048576" ;;
      stream-small) echo "--messages 15000 --resp-bytes 64" ;;
      stream-bulk)  echo "--messages 1024 --resp-bytes 65536" ;;
      *) echo "unknown scenario: $sc" >&2; exit 2 ;;
    esac
  else
    case "$sc" in
      cold-start)   echo "--iters 50 --resp-bytes 64" ;;
      unary-c1)     echo "--calls 10000 --threads 1 --warmup 500 --req-bytes 64 --resp-bytes 64" ;;
      unary-c8)     echo "--calls 40000 --threads 8 --warmup 500 --req-bytes 64 --resp-bytes 64" ;;
      unary-large)  echo "--calls 500 --threads 1 --warmup 20 --req-bytes 1048576 --resp-bytes 1048576" ;;
      stream-small) echo "--messages 50000 --resp-bytes 64" ;;
      stream-bulk)  echo "--messages 4096 --resp-bytes 65536" ;;
      *) echo "unknown scenario: $sc" >&2; exit 2 ;;
    esac
  fi
}

for sc in "${SCENARIOS[@]}"; do
  read -r -a SC_ARGS <<<"$(scenario_args "$sc")"
  for r in $(seq 1 "$RUNS"); do
    # Interleave impls across runs to reduce thermal/scheduler drift bias.
    for impl in "${IMPLS[@]}"; do
      bin="$EGRPC_CLIENT"
      [[ "$impl" == "upstream" ]] && bin="$UPSTREAM_CLIENT"
      log "run $r/$RUNS  $sc  [$impl] ..."
      line="$("$bin" --target "$TARGET" --ca "$RUN_TMP/server.pem" --scenario "$sc" "${SC_ARGS[@]}")"
      echo "$line" >>"$RAW_JSONL"
    done
  done
done

kill "$SERVER_PID" 2>/dev/null || true
wait "$SERVER_PID" 2>/dev/null || true
SERVER_PID=""

# ----------------------------------------------------------- format report ---
EGRPC_REV="$(git -C "$REPO_ROOT" describe --always --dirty 2>/dev/null || echo unknown)"

python3 - "$RAW_JSONL" "$EGRPC_REV" "$UPSTREAM_VER" "$RUNS" "$QUICK" "${JSON_OUT:-}" "${SCENARIOS_CSV}" <<'PY'
import json, statistics, sys, platform, subprocess

raw_path, egrpc_rev, up_ver, runs, quick, json_out, sc_csv = sys.argv[1:8]
scenarios = sc_csv.split(",")
rows = [json.loads(line) for line in open(raw_path) if line.strip()]

by_key = {}
for r in rows:
    by_key.setdefault((r["scenario"], r["impl"]), []).append(r)

def med(vals):
    return statistics.median(vals)

summary = {}
for (sc, impl), lst in by_key.items():
    summary.setdefault(sc, {})[impl] = {
        k: med([x[k] for x in lst])
        for k in ("ops", "ops_per_s", "mb_per_s", "p50_us", "p95_us", "p99_us",
                  "p999_us", "cpu_user_ms", "cpu_sys_ms", "cpu_us_per_op",
                  "ctx_switches", "threads_peak", "vmhwm_kb", "vmrss_kb", "secs")
    }

if json_out:
    with open(json_out, "w") as f:
        json.dump({
            "egrpc_rev": egrpc_rev,
            "upstream_version": up_ver,
            "runs": int(runs),
            "quick": bool(int(quick)),
            "summary": summary,
            "raw": rows,
        }, f, indent=2)

def ratio(a, b, higher_is_better=True):
    if not a or not b:
        return "-"
    if higher_is_better:
        r = a / b
        return f"**{r:.2f}x** faster" if r >= 1.0 else f"{1/r:.2f}x slower"
    else:
        r = b / a
        return f"**{r:.2f}x** lower" if r >= 1.0 else f"{1/r:.2f}x higher"

print(f"# egrpc vs upstream gRPC C++ {up_ver} — Performance Benchmark\n")
print(f"- **egrpc:** `{egrpc_rev}` (Release `-O3`, static `libegrpc.a`, same generated stubs & protobuf-lite as upstream)")
print(f"- **upstream:** gRPC C++ `{up_ver}` (Release `-O3`)")
print(f"- **Host:** {platform.machine()}, {platform.release()}, median of {runs} run(s)" + (" (`--quick`)" if int(quick) else ""))
print(f"- **Server:** native C++ upstream `grpc::Server` over TLS (`127.0.0.1`, pre-allocated payloads)\n")

print("## Summary (median across runs)\n")
print("| Scenario | Primary Throughput | egrpc | upstream | Delta | Client CPU / op (egrpc vs up) | Ctx Switches (egrpc vs up) | Peak RSS (egrpc vs up) |")
print("|---|---|---|---|---|---|---|---|")

for sc in scenarios:
    d = summary.get(sc, {})
    e = d.get("egrpc")
    u = d.get("upstream")
    if sc == "cold-start":
        metric = "p50 connect+RPC"
        ev = f"{e['p50_us']:.0f} µs (p99 {e['p99_us']:.0f})" if e else "-"
        uv = f"{u['p50_us']:.0f} µs (p99 {u['p99_us']:.0f})" if u else "-"
        dl = ratio(e["p50_us"], u["p50_us"], higher_is_better=False) if (e and u) else "-"
    elif sc in ("unary-large", "stream-bulk"):
        metric = "MB/s"
        ev = f"{e['mb_per_s']:.1f} MB/s" if e else "-"
        uv = f"{u['mb_per_s']:.1f} MB/s" if u else "-"
        dl = ratio(e["mb_per_s"], u["mb_per_s"], higher_is_better=True) if (e and u) else "-"
    elif sc == "stream-small":
        metric = "msgs/s"
        ev = f"{e['ops_per_s']:,.0f}/s" if e else "-"
        uv = f"{u['ops_per_s']:,.0f}/s" if u else "-"
        dl = ratio(e["ops_per_s"], u["ops_per_s"], higher_is_better=True) if (e and u) else "-"
    else:
        metric = "QPS"
        ev = f"{e['ops_per_s']:,.0f} (p50 {e['p50_us']:.0f}µs, p99 {e['p99_us']:.0f}µs)" if e else "-"
        uv = f"{u['ops_per_s']:,.0f} (p50 {u['p50_us']:.0f}µs, p99 {u['p99_us']:.0f}µs)" if u else "-"
        dl = ratio(e["ops_per_s"], u["ops_per_s"], higher_is_better=True) if (e and u) else "-"

    cpu_col = (
        f"{e['cpu_us_per_op']:.1f} µs vs {u['cpu_us_per_op']:.1f} µs ({ratio(e['cpu_us_per_op'], u['cpu_us_per_op'], False)})"
        if (e and u)
        else (f"{e['cpu_us_per_op']:.1f} µs" if e else f"{u['cpu_us_per_op']:.1f} µs")
    )
    cs_col = (
        f"{e['ctx_switches']:,.0f} vs {u['ctx_switches']:,.0f}"
        if (e and u)
        else (f"{e['ctx_switches']:,.0f}" if e else f"{u['ctx_switches']:,.0f}")
    )
    rss_col = (
        f"{e['vmhwm_kb']/1024:.1f} vs {u['vmhwm_kb']/1024:.1f} MiB"
        if (e and u)
        else (f"{e['vmhwm_kb']/1024:.1f} MiB" if e else f"{u['vmhwm_kb']/1024:.1f} MiB")
    )
    print(f"| `{sc}` | {metric} | {ev} | {uv} | {dl} | {cpu_col} | {cs_col} | {rss_col} |")

print("\n## Detailed Latency & CPU Breakdown\n")
print("| Scenario | Impl | Ops | Wall (s) | Throughput | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | User CPU (ms) | Sys CPU (ms) | CPU µs/op | CtxSw | Threads | VmHWM (MiB) |")
print("|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
for sc in scenarios:
    for impl in ("egrpc", "upstream"):
        x = summary.get(sc, {}).get(impl)
        if not x:
            continue
        tp = f"{x['mb_per_s']:.1f} MB/s" if sc in ("unary-large", "stream-bulk") else f"{x['ops_per_s']:,.0f}/s"
        p50 = f"{x['p50_us']:.0f}" if x["p50_us"] else "-"
        p95 = f"{x['p95_us']:.0f}" if x["p95_us"] else "-"
        p99 = f"{x['p99_us']:.0f}" if x["p99_us"] else "-"
        p999 = f"{x['p999_us']:.0f}" if x["p999_us"] else "-"
        print(
            f"| `{sc}` | {impl} | {x['ops']:,.0f} | {x['secs']:.3f} | {tp} | {p50} | {p95} | {p99} | {p999} | "
            f"{x['cpu_user_ms']:.1f} | {x['cpu_sys_ms']:.1f} | {x['cpu_us_per_op']:.2f} | "
            f"{x['ctx_switches']:,.0f} | {x['threads_peak']:.0f} | {x['vmhwm_kb']/1024:.1f} |"
        )
PY
