// egrpc — unit tests for CallCredentials, CompositeChannelCredentials,
// templated ClientContext::set_deadline, GRPC_ARG_MAX_CONCURRENT_STREAMS,
// real-world compatibility headers (<grpc/compression.h>, <grpc/grpc.h>,
// <grpcpp/resource_quota.h>, <grpcpp/support/config.h>), and ChannelConfig
// parity (client_cert_pem, client_key_pem, default_authority,
// ssl_target_name_override, call_credentials). Suite "credentials_compat".

#include <grpc/compression.h>
#include <grpc/grpc.h>
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/impl/client_unary_call.h>
#include <grpcpp/impl/rpc_method.h>
#include <grpcpp/resource_quota.h>
#include <grpcpp/security/auth_context.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/channel_arguments.h>
#include <grpcpp/support/config.h>
#include <grpcpp/support/sync_stream.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <ratio>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "api/create_channel_internal.h"
#include "doctest/doctest.h"
#include "egrpc/channel_config.h"

namespace {

const grpc::internal::RpcMethod kUnaryMethod("/pkg.DemoService/DoThing",
                                             grpc::internal::RpcMethod::NORMAL_RPC);
const grpc::internal::RpcMethod kStreamMethod("/pkg.DemoService/Watch",
                                              grpc::internal::RpcMethod::SERVER_STREAMING);

struct RecordedCall {
  std::string service_url;
  std::string method_name;
  std::string transport_security_type;
  bool is_peer_authenticated = false;
};

class RecordingPlugin final : public grpc::MetadataCredentialsPlugin {
 public:
  RecordingPlugin(std::shared_ptr<RecordedCall> out, std::multimap<std::string, std::string> md,
                  grpc::Status status = grpc::Status::OK,
                  std::chrono::milliseconds delay = std::chrono::milliseconds(0),
                  std::shared_ptr<std::atomic<int>> invocations = nullptr)
      : out_(std::move(out)),
        md_(std::move(md)),
        status_(std::move(status)),
        delay_(delay),
        invocations_(std::move(invocations)) {}

  grpc::Status GetMetadata(grpc::string_ref service_url, grpc::string_ref method_name,
                           const grpc::AuthContext& channel_auth_context,
                           std::multimap<grpc::string, grpc::string>* metadata) override {
    if (invocations_) invocations_->fetch_add(1, std::memory_order_relaxed);
    if (out_) {
      out_->service_url.assign(service_url.data(), service_url.size());
      out_->method_name.assign(method_name.data(), method_name.size());
      out_->is_peer_authenticated = channel_auth_context.IsPeerAuthenticated();
      auto vals = channel_auth_context.FindPropertyValues("transport_security_type");
      if (!vals.empty()) {
        out_->transport_security_type.assign(vals[0].data(), vals[0].size());
      }
    }
    if (delay_.count() > 0) std::this_thread::sleep_for(delay_);
    if (!status_.ok()) return status_;
    for (const auto& kv : md_) {
      metadata->emplace(kv.first, kv.second);
    }
    return grpc::Status::OK;
  }

  grpc::string DebugString() override { return "RecordingPlugin"; }

 private:
  std::shared_ptr<RecordedCall> out_;
  std::multimap<std::string, std::string> md_;
  grpc::Status status_;
  std::chrono::milliseconds delay_;
  std::shared_ptr<std::atomic<int>> invocations_;
};

// Deterministic callback plugin: runs `on_enter` synchronously during
// GetMetadata (used to trigger TryCancel without sleep races).
class CallbackPlugin final : public grpc::MetadataCredentialsPlugin {
 public:
  CallbackPlugin(std::function<grpc::Status()> fn,
                 std::shared_ptr<std::atomic<int>> invocations = nullptr)
      : fn_(std::move(fn)), invocations_(std::move(invocations)) {}

  grpc::Status GetMetadata(grpc::string_ref /*service_url*/, grpc::string_ref /*method_name*/,
                           const grpc::AuthContext& /*channel_auth_context*/,
                           std::multimap<grpc::string, grpc::string>* metadata) override {
    if (invocations_) invocations_->fetch_add(1, std::memory_order_relaxed);
    grpc::Status s = fn_ ? fn_() : grpc::Status::OK;
    if (s.ok()) metadata->emplace("x-cb", "ok");
    return s;
  }

 private:
  std::function<grpc::Status()> fn_;
  std::shared_ptr<std::atomic<int>> invocations_;
};

std::shared_ptr<grpc::ChannelCredentials> DefaultSsl() {
  return grpc::SslCredentials(grpc::SslCredentialsOptions{});
}

}  // namespace

TEST_SUITE("credentials_compat") {
  TEST_CASE("AccessTokenCredentials emits Bearer token and redacts DebugString") {
    auto creds = grpc::AccessTokenCredentials("secret-device-jwt");
    REQUIRE(creds != nullptr);
    CHECK(creds->DebugString().find("secret-device-jwt") == std::string::npos);

    grpc::internal::SimpleAuthContext auth_ctx;
    std::multimap<std::string, std::string> md;
    const grpc::Status s =
        creds->egrpc_apply_metadata("https://api.example.com/pkg.Svc", "Do", auth_ctx, &md);
    CHECK(s.ok());
    auto it = md.find("authorization");
    REQUIRE(it != md.end());
    CHECK(it->second == "Bearer secret-device-jwt");
  }

  TEST_CASE("AccessTokenCredentials rejects non-printable characters") {
    auto creds = grpc::AccessTokenCredentials("bad\r\ntoken");
    REQUIRE(creds != nullptr);
    grpc::internal::SimpleAuthContext auth_ctx;
    std::multimap<std::string, std::string> md;
    const grpc::Status s =
        creds->egrpc_apply_metadata("https://api.example.com/pkg.Svc", "Do", auth_ctx, &md);
    CHECK(s.error_code() == grpc::StatusCode::UNAVAILABLE);
    CHECK(md.empty());
  }

  TEST_CASE("MetadataCredentialsFromPlugin null plugin returns nullptr") {
    CHECK(grpc::MetadataCredentialsFromPlugin(nullptr) == nullptr);
  }

  TEST_CASE("MetadataCredentialsFromPlugin validates metadata and maps errors to UNAVAILABLE") {
    grpc::internal::SimpleAuthContext auth_ctx;
    SUBCASE("plugin error maps to UNAVAILABLE with upstream prefix") {
      auto rec = std::make_shared<RecordedCall>();
      auto creds = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          rec, std::multimap<std::string, std::string>{},
          grpc::Status(grpc::StatusCode::PERMISSION_DENIED, "token expired")));
      std::multimap<std::string, std::string> md;
      const grpc::Status s =
          creds->egrpc_apply_metadata("https://iot.example.com/pkg.Svc", "Do", auth_ctx, &md);
      CHECK(s.error_code() == grpc::StatusCode::UNAVAILABLE);
      CHECK(
          s.error_message().find("Getting metadata from plugin failed with error: token expired") !=
          std::string::npos);
    }

    SUBCASE("illegal metadata key or value maps to UNAVAILABLE") {
      const std::vector<std::pair<std::string, std::string>> bad_pairs = {
          {"", "val"},
          {"-bin", std::string("\x00\x01", 2)},
          {"-bin", "ascii-text"},
          {"Upper-Case", "val"},
          {":authority", "evil.example"},
          {"content-type", "text/plain"},
          {"connection", "keep-alive"},
          {"x-token", "bad\nval"},
      };
      for (const auto& pair : bad_pairs) {
        CAPTURE(pair.first);
        auto creds = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
            nullptr, std::multimap<std::string, std::string>{pair}));
        std::multimap<std::string, std::string> md;
        const grpc::Status s =
            creds->egrpc_apply_metadata("https://iot.example.com/pkg.Svc", "Do", auth_ctx, &md);
        CHECK(s.error_code() == grpc::StatusCode::UNAVAILABLE);
        CHECK(md.empty());
      }
    }

    SUBCASE("-bin metadata values may contain arbitrary binary bytes") {
      std::string bin_val("\x00\x01\xff", 3);
      auto creds = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          nullptr, std::multimap<std::string, std::string>{{"x-auth-bin", bin_val}}));
      std::multimap<std::string, std::string> md;
      const grpc::Status s =
          creds->egrpc_apply_metadata("https://iot.example.com/pkg.Svc", "Do", auth_ctx, &md);
      CHECK(s.ok());
      auto it = md.find("x-auth-bin");
      REQUIRE(it != md.end());
      CHECK(it->second == bin_val);
    }
  }

  TEST_CASE("CompositeCallCredentials and CompositeChannelCredentials null/insecure guards") {
    auto tok1 = grpc::AccessTokenCredentials("t1");
    auto tok2 = grpc::AccessTokenCredentials("t2");

    CHECK(grpc::CompositeCallCredentials(nullptr, tok2) == nullptr);
    CHECK(grpc::CompositeCallCredentials(tok1, nullptr) == nullptr);

    auto combined_call = grpc::CompositeCallCredentials(tok1, tok2);
    REQUIRE(combined_call != nullptr);
    grpc::internal::SimpleAuthContext auth_ctx;
    std::multimap<std::string, std::string> md;
    CHECK(combined_call->egrpc_apply_metadata("https://h/s", "m", auth_ctx, &md).ok());
    CHECK(md.count("authorization") == 2u);

    // Never attach call credentials to insecure channel credentials or null.
    CHECK(grpc::CompositeChannelCredentials(nullptr, tok1) == nullptr);
    CHECK(grpc::CompositeChannelCredentials(DefaultSsl(), nullptr) == nullptr);
    CHECK(grpc::CompositeChannelCredentials(grpc::InsecureChannelCredentials(), tok1) == nullptr);

    auto comp_ch = grpc::CompositeChannelCredentials(DefaultSsl(), tok1);
    REQUIRE(comp_ch != nullptr);
    CHECK(comp_ch->egrpc_secure());
    REQUIRE(comp_ch->egrpc_call_credentials() != nullptr);

    // Nested composition accumulates both call credentials.
    auto nested_ch = grpc::CompositeChannelCredentials(comp_ch, tok2);
    REQUIRE(nested_ch != nullptr);
    md.clear();
    CHECK(nested_ch->egrpc_call_credentials()
              ->egrpc_apply_metadata("https://h/s", "m", auth_ctx, &md)
              .ok());
    CHECK(md.count("authorization") == 2u);
  }

  TEST_CASE("service_url construction strips :443, preserves custom ports, and runs on caller") {
    SUBCASE("default port 443 stripped from service_url") {
      auto rec = std::make_shared<RecordedCall>();
      // Return plugin error so the call never attempts a network connect.
      auto plugin = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          rec, std::multimap<std::string, std::string>{},
          grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "stop-here")));
      auto ch = grpc::CreateChannel("api.device.example:443",
                                    grpc::CompositeChannelCredentials(DefaultSsl(), plugin));
      grpc::ClientContext ctx;
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::UNAVAILABLE);
      CHECK(ctx.egrpc_status_is_local());
      CHECK(rec->service_url == "https://api.device.example/pkg.DemoService");
      CHECK(rec->method_name == "DoThing");
      CHECK(rec->transport_security_type == "ssl");
      CHECK_FALSE(rec->is_peer_authenticated);
    }

    SUBCASE("non-443 port preserved and per-call set_authority reflected") {
      auto rec = std::make_shared<RecordedCall>();
      auto plugin = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          rec, std::multimap<std::string, std::string>{},
          grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "stop-here")));
      auto ch = grpc::CreateChannel("127.0.0.1:8443", DefaultSsl());
      grpc::ClientContext ctx;
      ctx.set_authority("tenant.example:9443");
      ctx.set_credentials(plugin);
      CHECK(ctx.credentials() == plugin);
      auto raw = grpc::internal::StartServerStreamRaw(ch.get(), kStreamMethod, &ctx, "");
      REQUIRE(raw != nullptr);
      std::string msg;
      CHECK_FALSE(raw->ReadRaw(&msg));
      const grpc::Status s = raw->Finish();
      CHECK(s.error_code() == grpc::StatusCode::UNAVAILABLE);
      CHECK(ctx.egrpc_status_is_local());
      CHECK(rec->service_url == "https://tenant.example:9443/pkg.DemoService");
      CHECK(rec->method_name == "Watch");
    }

    SUBCASE("pre-cancelled call does not invoke plugin") {
      auto calls = std::make_shared<std::atomic<int>>(0);
      auto plugin = grpc::MetadataCredentialsFromPlugin(
          std::make_unique<RecordingPlugin>(nullptr, std::multimap<std::string, std::string>{},
                                            grpc::Status::OK, std::chrono::milliseconds(0), calls));
      auto ch = grpc::CreateChannel("127.0.0.1:1",
                                    grpc::CompositeChannelCredentials(DefaultSsl(), plugin));
      grpc::ClientContext ctx;
      ctx.TryCancel();
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
      CHECK(calls->load() == 0);
    }

    SUBCASE("slow failing plugin does not mask deadline expiry or cancellation") {
      auto per_call_runs = std::make_shared<std::atomic<int>>(0);
      auto failing_plugin = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          nullptr, std::multimap<std::string, std::string>{},
          grpc::Status(grpc::StatusCode::PERMISSION_DENIED, "slow-err"),
          std::chrono::milliseconds(40)));
      auto second_plugin = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          nullptr, std::multimap<std::string, std::string>{{"x-k2", "v2"}}, grpc::Status::OK,
          std::chrono::milliseconds(0), per_call_runs));
      auto ch = grpc::CreateChannel(
          "127.0.0.1:1", grpc::CompositeChannelCredentials(DefaultSsl(), failing_plugin));
      {
        grpc::ClientContext ctx;
        ctx.set_credentials(second_plugin);
        ctx.set_deadline(std::chrono::steady_clock::now() + std::chrono::milliseconds(10));
        std::string resp;
        const grpc::Status s =
            grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
        CHECK(s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);
        CHECK(ctx.egrpc_status_is_local());
        CHECK(per_call_runs->load() == 0);
      }
      {
        grpc::ClientContext ctx;
        std::mutex mu;
        std::condition_variable cv;
        bool entered = false;
        bool cancelled = false;
        auto latch_fail = grpc::MetadataCredentialsFromPlugin(std::make_unique<CallbackPlugin>([&] {
          std::unique_lock<std::mutex> lk(mu);
          entered = true;
          cv.notify_one();
          cv.wait(lk, [&] { return cancelled; });
          return grpc::Status(grpc::StatusCode::PERMISSION_DENIED, "slow-err");
        }));
        auto ch_latch = grpc::CreateChannel(
            "127.0.0.1:1", grpc::CompositeChannelCredentials(DefaultSsl(), latch_fail));
        ctx.set_credentials(second_plugin);
        std::thread canceller([&] {
          std::unique_lock<std::mutex> lk(mu);
          cv.wait(lk, [&] { return entered; });
          ctx.TryCancel();
          cancelled = true;
          cv.notify_one();
        });
        std::string resp;
        const grpc::Status s =
            grpc::internal::BlockingUnaryCallRaw(ch_latch.get(), kUnaryMethod, &ctx, "", &resp);
        canceller.join();
        CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
        CHECK(ctx.egrpc_status_is_local());
        CHECK(per_call_runs->load() == 0);
      }
    }

    SUBCASE("nested CompositeCallCredentials skips second callback on deadline or cancellation") {
      auto second_runs = std::make_shared<std::atomic<int>>(0);
      auto second_plugin = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          nullptr, std::multimap<std::string, std::string>{{"x-k2", "v2"}}, grpc::Status::OK,
          std::chrono::milliseconds(0), second_runs));

      // Deadline expires during first child of CompositeCallCredentials.
      {
        auto slow_first = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
            nullptr, std::multimap<std::string, std::string>{{"x-k1", "v1"}}, grpc::Status::OK,
            std::chrono::milliseconds(40)));
        auto nested = grpc::CompositeCallCredentials(slow_first, second_plugin);
        auto ch = grpc::CreateChannel("127.0.0.1:1",
                                      grpc::CompositeChannelCredentials(DefaultSsl(), nested));
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::steady_clock::now() + std::chrono::milliseconds(10));
        std::string resp;
        const grpc::Status s =
            grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
        CHECK(s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);
        CHECK(ctx.egrpc_status_is_local());
        CHECK(second_runs->load() == 0);
      }

      // TryCancel fires during first child of nested CompositeCallCredentials.
      {
        grpc::ClientContext ctx;
        auto cancel_first =
            grpc::MetadataCredentialsFromPlugin(std::make_unique<CallbackPlugin>([&ctx] {
              ctx.TryCancel();
              return grpc::Status::OK;
            }));
        auto nested = grpc::CompositeCallCredentials(
            grpc::CompositeCallCredentials(grpc::AccessTokenCredentials("tok"), cancel_first),
            second_plugin);
        auto ch = grpc::CreateChannel("127.0.0.1:1",
                                      grpc::CompositeChannelCredentials(DefaultSsl(), nested));
        std::string resp;
        const grpc::Status s =
            grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
        CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
        CHECK(ctx.egrpc_status_is_local());
        CHECK(second_runs->load() == 0);
      }
    }

    SUBCASE("slow succeeding channel plugin skips per-call plugin when deadline expires") {
      auto per_call_runs = std::make_shared<std::atomic<int>>(0);
      auto slow_ok = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          nullptr, std::multimap<std::string, std::string>{{"x-k", "v"}}, grpc::Status::OK,
          std::chrono::milliseconds(40)));
      auto second_plugin = grpc::MetadataCredentialsFromPlugin(std::make_unique<RecordingPlugin>(
          nullptr, std::multimap<std::string, std::string>{{"x-k2", "v2"}}, grpc::Status::OK,
          std::chrono::milliseconds(0), per_call_runs));
      auto ch = grpc::CreateChannel("127.0.0.1:1",
                                    grpc::CompositeChannelCredentials(DefaultSsl(), slow_ok));
      grpc::ClientContext ctx;
      ctx.set_credentials(second_plugin);
      ctx.set_deadline(std::chrono::steady_clock::now() + std::chrono::milliseconds(10));
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);
      CHECK(ctx.egrpc_status_is_local());
      CHECK(per_call_runs->load() == 0);
    }
  }

  TEST_CASE("ClientContext::set_deadline supports steady_clock and other chrono clocks") {
    auto ch = grpc::CreateChannel("127.0.0.1:1", DefaultSsl());

    SUBCASE("past steady_clock deadline fails immediately with DEADLINE_EXCEEDED") {
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::steady_clock::now() - std::chrono::milliseconds(5));
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);
      CHECK(ctx.egrpc_status_is_local());
    }

    SUBCASE("steady_clock::time_point::min fails immediately without overflow") {
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::steady_clock::time_point::min());
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);
    }

    SUBCASE("steady_clock::time_point::max means no deadline") {
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::steady_clock::time_point::max());
      CHECK(ctx.deadline() == std::chrono::system_clock::time_point::max());
      ctx.TryCancel();
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
    }

    SUBCASE("future steady_clock deadline converts deadline() near system_clock::now() + delta") {
      grpc::ClientContext ctx;
      const auto before = std::chrono::system_clock::now();
      ctx.set_deadline(std::chrono::steady_clock::now() + std::chrono::seconds(5));
      const auto after = std::chrono::system_clock::now();
      CHECK(ctx.deadline() >= before + std::chrono::seconds(4));
      CHECK(ctx.deadline() <= after + std::chrono::seconds(6));
    }

    SUBCASE("overwriting steady_clock deadline with system_clock resets steady deadline") {
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::steady_clock::now() - std::chrono::seconds(10));
      ctx.set_deadline(std::chrono::system_clock::time_point::max());
      ctx.TryCancel();
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
    }

    SUBCASE("coarse system_clock duration compiles via template overload") {
      grpc::ClientContext ctx;
      using CoarseTp = std::chrono::time_point<std::chrono::system_clock, std::chrono::seconds>;
      ctx.set_deadline(CoarseTp(std::chrono::seconds(1)));  // 1970-01-01 + 1s (past)
      std::string resp;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &ctx, "", &resp);
      CHECK(s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);
    }

    SUBCASE(
        "extreme custom clock near int64 max/min with coarse seconds deadline has no overflow") {
      struct NearMaxClock {
        using duration = std::chrono::nanoseconds;
        using time_point = std::chrono::time_point<NearMaxClock>;
        static time_point now() {
          return time_point(duration::max() - std::chrono::milliseconds(500));
        }
      };
      // 9,223,372,037 s > INT64_MAX ns (~9,223,372,036.854 s), ~645 ms ahead of
      // NearMaxClock::now().
      using CoarseMaxTp = std::chrono::time_point<NearMaxClock, std::chrono::seconds>;
      const auto steady_before = std::chrono::steady_clock::now();
      const auto converted =
          grpc::internal::ToSteadyDeadline(CoarseMaxTp(std::chrono::seconds(9223372037LL)));
      CHECK(converted > steady_before + std::chrono::milliseconds(400));
      CHECK(converted < steady_before + std::chrono::seconds(2));

      struct NearMinClock {
        using duration = std::chrono::nanoseconds;
        using time_point = std::chrono::time_point<NearMinClock>;
        static time_point now() {
          return time_point(duration::min() + std::chrono::milliseconds(500));
        }
      };
      using CoarseMinTp = std::chrono::time_point<NearMinClock, std::chrono::seconds>;
      const auto converted_min =
          grpc::internal::ToSteadyDeadline(CoarseMinTp(std::chrono::seconds(-9223372035LL)));
      CHECK(converted_min > steady_before + std::chrono::milliseconds(500));
      CHECK(converted_min < steady_before + std::chrono::seconds(3));

      // Near steady_clock::time_point::max() must saturate cleanly to max()
      // and never overflow EventThread::AddTimer on an actual RPC under UBSan.
      grpc::ClientContext far_ctx;
      far_ctx.set_deadline(std::chrono::steady_clock::time_point::max() -
                           std::chrono::nanoseconds(1));
      CHECK(far_ctx.deadline() == std::chrono::system_clock::time_point::max());
      std::string far_resp;
      const grpc::Status far_s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &far_ctx, "", &far_resp);
      CHECK(far_s.error_code() == grpc::StatusCode::UNAVAILABLE);

      // Floating-point durations (duration<double>) and non-integral ratios
      // (ratio<1, 3>) must compile and convert cleanly.
      using DoubleSteadyTp =
          std::chrono::time_point<std::chrono::steady_clock, std::chrono::duration<double>>;
      const auto dbl_dl = DoubleSteadyTp(
          std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()) +
          std::chrono::duration<double>(0.5));
      grpc::ClientContext dbl_ctx;
      dbl_ctx.set_deadline(dbl_dl);
      CHECK(dbl_ctx.deadline() > std::chrono::system_clock::now());

      using ThirdSec = std::chrono::duration<int64_t, std::ratio<1, 3>>;
      using ThirdSysTp = std::chrono::time_point<std::chrono::system_clock, ThirdSec>;
      const auto third_dl =
          std::chrono::time_point_cast<ThirdSec>(std::chrono::system_clock::now()) + ThirdSec(6);
      grpc::ClientContext third_ctx;
      third_ctx.set_deadline(ThirdSysTp(third_dl));
      CHECK(third_ctx.deadline() > std::chrono::system_clock::now());

      // Signed 64-bit femtosecond clock at -5000 s vs deadline at +5000 s:
      // difference is 10^19 fs (> INT64_MAX), must not overflow subtraction.
      struct FemtoClock {
        using duration = std::chrono::duration<int64_t, std::femto>;
        using time_point = std::chrono::time_point<FemtoClock>;
        static time_point now() {
          return time_point(std::chrono::duration_cast<duration>(std::chrono::seconds(-5000)));
        }
      };
      const auto femto_dl = FemtoClock::time_point(
          std::chrono::duration_cast<FemtoClock::duration>(std::chrono::seconds(5000)));
      const auto femto_steady = grpc::internal::ToSteadyDeadline(femto_dl);
      CHECK(femto_steady > steady_before + std::chrono::seconds(9995));
      CHECK(femto_steady < steady_before + std::chrono::seconds(10005));

      // Exotic ratio<1, 1000000001> where an unchecked integral duration_cast
      // to nanoseconds would overflow `ticks * 10^9` before dividing by 10^9+1.
      struct OddRatioClock {
        using duration = std::chrono::duration<int64_t, std::ratio<1, 1000000001LL>>;
        using time_point = std::chrono::time_point<OddRatioClock>;
        static time_point now() { return time_point(duration(0)); }
      };
      const auto odd_dl = OddRatioClock::time_point(OddRatioClock::duration(10000000010LL));
      grpc::ClientContext odd_ctx;
      odd_ctx.set_deadline(odd_dl);
      const auto odd_steady = grpc::internal::ToSteadyDeadline(odd_dl);
      CHECK(odd_steady > steady_before + std::chrono::seconds(9));
      CHECK(odd_steady < steady_before + std::chrono::seconds(12));

      // Pre-1970 wall clock (now = -1 s) with max - 1ns deadline must saturate
      // to SteadyTp::max() without signed overflow in `wall_deadline - now`.
      struct Pre1970Clock {
        using duration = std::chrono::nanoseconds;
        using time_point = std::chrono::time_point<Pre1970Clock>;
        static time_point now() { return time_point(std::chrono::seconds(-1)); }
      };
      CHECK(grpc::internal::ToSteadyDeadline(Pre1970Clock::time_point::max() -
                                             std::chrono::nanoseconds(1)) ==
            std::chrono::steady_clock::time_point::max());

      // Native system_clock::max() - 1ns RPC saturates cleanly without UBSan UB.
      grpc::ClientContext sys_far_ctx;
      sys_far_ctx.set_deadline(std::chrono::system_clock::time_point::max() -
                               std::chrono::nanoseconds(1));
      std::string sys_far_resp;
      const grpc::Status sys_far_s = grpc::internal::BlockingUnaryCallRaw(
          ch.get(), kUnaryMethod, &sys_far_ctx, "", &sys_far_resp);
      CHECK(sys_far_s.error_code() == grpc::StatusCode::UNAVAILABLE);

      // NaN floating-point deadline fails fast as expired instead of UB.
      const auto nan_dl =
          DoubleSteadyTp(std::chrono::duration<double>(std::numeric_limits<double>::quiet_NaN()));
      grpc::ClientContext nan_ctx;
      nan_ctx.set_deadline(nan_dl);
      std::string nan_resp;
      const grpc::Status nan_s =
          grpc::internal::BlockingUnaryCallRaw(ch.get(), kUnaryMethod, &nan_ctx, "", &nan_resp);
      CHECK(nan_s.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED);

      // Huge epoch offset where double subtraction would cancel to 0 while
      // long double difference is 2^40 s (> SteadyTp::max): must saturate
      // cleanly before casting to SteadyDur (no float-cast-overflow UB).
      struct HugeEpochLongDoubleClock {
        using duration = std::chrono::duration<long double>;
        using time_point = std::chrono::time_point<HugeEpochLongDoubleClock>;
        static time_point now() { return time_point(duration(std::ldexp(1.0L, 100))); }
      };
      if (std::numeric_limits<long double>::digits > std::numeric_limits<double>::digits) {
        const auto huge_ld_dl = HugeEpochLongDoubleClock::now() +
                                HugeEpochLongDoubleClock::duration(std::ldexp(1.0L, 40));
        CHECK(grpc::internal::ToSteadyDeadline(huge_ld_dl) ==
              std::chrono::steady_clock::time_point::max());
      }

      // Same-period integral clock near INT64_MAX with non-power-of-two ticks
      // (600 ms at INT64_MAX - 6): subtracting ticks before scaling to long
      // double must preserve a 5-tick (3 s) deadline instead of rounding to 0.
      struct NearMax600MsClock {
        using duration = std::chrono::duration<int64_t, std::ratio<3, 5>>;
        using time_point = std::chrono::time_point<NearMax600MsClock>;
        static time_point now() { return time_point(duration(duration::max().count() - 6)); }
      };
      const auto tick3s_dl = NearMax600MsClock::now() + NearMax600MsClock::duration(5);
      const auto tick3s_steady = grpc::internal::ToSteadyDeadline(tick3s_dl);
      CHECK(tick3s_steady > steady_before + std::chrono::seconds(2));
      CHECK(tick3s_steady < steady_before + std::chrono::seconds(5));

      // Billion-second ticks at 2^60 vs 2^60 + 10: must saturate cleanly
      // without overflowing duration_cast<nanoseconds>.
      struct BillionSecClock {
        using duration = std::chrono::duration<int64_t, std::ratio<1000000000LL, 1>>;
        using time_point = std::chrono::time_point<BillionSecClock>;
        static time_point now() { return time_point(duration(int64_t{1} << 60)); }
      };
      CHECK(grpc::internal::ToSteadyDeadline(BillionSecClock::time_point(BillionSecClock::duration(
                (int64_t{1} << 60) + 10))) == std::chrono::steady_clock::time_point::max());

      // Extreme floating-point ratio whose ratio_divide against nanoseconds
      // would overflow intmax_t at compile time if instantiated.
      struct HugeRatioDoubleClock {
        using duration = std::chrono::duration<double, std::ratio<10000000001LL, 10000000003LL>>;
        using time_point = std::chrono::time_point<HugeRatioDoubleClock>;
        static time_point now() { return time_point(duration(0.0)); }
      };
      const auto huge_ratio_dl =
          HugeRatioDoubleClock::time_point(HugeRatioDoubleClock::duration(5.0));
      grpc::ClientContext huge_ratio_ctx;
      huge_ratio_ctx.set_deadline(huge_ratio_dl);
      const auto huge_ratio_steady = grpc::internal::ToSteadyDeadline(huge_ratio_dl);
      CHECK(huge_ratio_steady > steady_before + std::chrono::seconds(4));
      CHECK(huge_ratio_steady < steady_before + std::chrono::seconds(7));
    }
  }

  TEST_CASE(
      "Server-only GRPC_ARG_MAX_CONCURRENT_STREAMS ignored on client; compat headers compile") {
    grpc::ChannelArguments args;
    // Upstream chttp2 ignores GRPC_ARG_MAX_CONCURRENT_STREAMS on clients.
    args.SetInt(GRPC_ARG_MAX_CONCURRENT_STREAMS, 64);

    // Real-world compatibility types: ResourceQuota, grpc::string, grpc/compression.h.
    grpc::ResourceQuota quota("otlp-quota");
    quota.SetMaxThreads(4).Resize(1024 * 1024).SetMaxOutstandingStreams(32);
    args.SetResourceQuota(quota);
    args.SetCompressionAlgorithm(GRPC_COMPRESS_GZIP);
    grpc::string s = grpc::to_string(42);
    CHECK(s == "42");

    egrpc::internal::ShimChannelSetup setup;
    CHECK(egrpc::internal::BuildShimChannelSetup("127.0.0.1:443", DefaultSsl(), args, &setup).ok());
    CHECK(setup.options.http2.max_concurrent_streams == 8u);
  }

  TEST_CASE("ChannelConfig validates inline mTLS PEM, authority, SSL override, call_credentials") {
    egrpc::ChannelConfig c;
    std::string err;

    // Inline PEM cert+key must be paired.
    c.client_cert_pem = "CERT";
    CHECK_FALSE(c.Validate(&err));
    c.client_key_pem = "KEY";
    CHECK(c.Validate(&err));

    // Cannot mix file paths and inline PEM.
    c.client_cert_path = "/tmp/c.pem";
    c.client_key_path = "/tmp/k.pem";
    CHECK_FALSE(c.Validate(&err));

    // Reset paths; test authority and SSL override validation.
    c.client_cert_path.clear();
    c.client_key_path.clear();
    c.default_authority = "svc.internal:443";
    c.ssl_target_name_override = "cert.internal";
    c.call_credentials = grpc::AccessTokenCredentials("tok");
    CHECK(c.Validate(&err));

    c.default_authority = "bad\nauth";
    CHECK_FALSE(c.Validate(&err));
    c.default_authority.clear();

    c.ssl_target_name_override = "bad\x01host";
    CHECK_FALSE(c.Validate(&err));

    c.ssl_target_name_override = "[localhost]";
    CHECK_FALSE(c.Validate(&err));

    // AuthContext iterator + empty default-constructed string_ref (UBSan check).
    grpc::internal::SimpleAuthContext auth;
    auth.AddProperty("empty_prop", grpc::string_ref());
    auth.AddProperty("custom", "value");
    CHECK(auth.SetPeerIdentityPropertyName("custom"));
    CHECK(auth.IsPeerAuthenticated());
    CHECK(auth.GetPeerIdentityPropertyName() == "custom");
    REQUIRE(auth.GetPeerIdentity().size() == 1u);
    CHECK(auth.GetPeerIdentity()[0] == "value");
    auto empty_vals = auth.FindPropertyValues("empty_prop");
    REQUIRE(empty_vals.size() == 1u);
    CHECK(empty_vals[0].empty());
    int count = 0;
    for (auto it = auth.begin(); it != auth.end(); ++it) {
      ++count;
    }
    CHECK(count == 3);
  }
}
