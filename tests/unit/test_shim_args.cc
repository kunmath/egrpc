// egrpc — unit tests for the M6 shim wiring (design §4.4, §4.5, §5.2, §5.3):
// grpc::ClientContext wait_for_ready / egrpc_status_is_local accessors and the
// grpc::ChannelArguments keys that CreateCustomChannel honors (keepalive,
// reconnect backoff, message sizes, primary user-agent, client idle timeout,
// default authority, SSL target name override). Suite "shim_args".
//
// Also covers Fix #3 (design §4.6 prerequisite, §5.7): a ClientContext that
// was TryCancel()ed before the call is issued fails with CANCELLED and
// egrpc_status_is_local() == true, for both the unary and server-streaming
// shim entry points — without ever submitting to the EventThread (so no
// network is needed: the channel stays IDLE and never resolves/connects).

#include <atomic>
#include <chrono>
#include <limits>
#include <map>
#include <memory>
#include <string>

#include "api/client_stream_raw_internal.h"
#include "api/create_channel_internal.h"
#include "api/target_parse.h"
#include "core/call_state.h"
#include "core/channel_impl.h"
#include "doctest/doctest.h"
#include "grpcpp/channel.h"
#include "grpcpp/client_context.h"
#include "grpcpp/create_channel.h"
#include "grpcpp/grpcpp.h"
#include "grpcpp/impl/client_unary_call.h"
#include "grpcpp/impl/rpc_method.h"
#include "grpcpp/security/credentials.h"
#include "grpcpp/support/channel_arguments.h"
#include "grpcpp/support/sync_stream.h"

namespace {

// Returns the stored int for `key`, or `fallback` when absent.
int IntOr(const grpc::ChannelArguments& args, const std::string& key, int fallback) {
  const auto& ints = args.egrpc_ints();
  auto it = ints.find(key);
  return it == ints.end() ? fallback : it->second;
}

const grpc::internal::RpcMethod kUnaryMethod("/test.Svc/Unary",
                                             grpc::internal::RpcMethod::NORMAL_RPC);
const grpc::internal::RpcMethod kStreamMethod("/test.Svc/Stream",
                                              grpc::internal::RpcMethod::SERVER_STREAMING);

// Port 1 on loopback: nothing listens there, but pre-cancelled calls must
// never get as far as resolving or connecting anyway.
std::shared_ptr<grpc::Channel> MakeIdleChannel() {
  return grpc::CreateChannel("127.0.0.1:1", grpc::SslCredentials(grpc::SslCredentialsOptions{}));
}

std::shared_ptr<grpc::ChannelCredentials> DefaultSsl() {
  return grpc::SslCredentials(grpc::SslCredentialsOptions{});
}

grpc::Status Setup(const grpc::ChannelArguments& args, egrpc::internal::ShimChannelSetup* out,
                   std::shared_ptr<grpc::ChannelCredentials> creds = DefaultSsl(),
                   const std::string& target = "127.0.0.1:1") {
  return egrpc::internal::BuildShimChannelSetup(target, creds, args, out);
}

}  // namespace

TEST_SUITE("shim_args") {
  TEST_CASE("ClientContext wait_for_ready defaults to false and toggles") {
    grpc::ClientContext ctx;
    CHECK_FALSE(ctx.wait_for_ready());

    ctx.set_wait_for_ready(true);
    CHECK(ctx.wait_for_ready());

    // Idempotent re-set keeps the value.
    ctx.set_wait_for_ready(true);
    CHECK(ctx.wait_for_ready());

    ctx.set_wait_for_ready(false);
    CHECK_FALSE(ctx.wait_for_ready());
  }

  TEST_CASE("CreateCustomChannel setup: malformed bracketed SSL override is INVALID_ARGUMENT") {
    for (const char* bad : {"[localhost]", "[::1", "[::1]x"}) {
      CAPTURE(bad);
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride(bad);
      egrpc::internal::ShimChannelSetup setup;
      CHECK(Setup(args, &setup).error_code() == grpc::StatusCode::INVALID_ARGUMENT);
    }
  }

  TEST_CASE("ClientContext set_fail_fast is the inverse of set_wait_for_ready") {
    grpc::ClientContext ctx;
    ctx.set_fail_fast(false);
    CHECK(ctx.wait_for_ready());
    ctx.set_fail_fast(true);
    CHECK_FALSE(ctx.wait_for_ready());
    ctx.set_wait_for_ready(true);
    ctx.set_fail_fast(true);
    CHECK_FALSE(ctx.wait_for_ready());
  }

  TEST_CASE("ClientContext compression algorithm is stored; corking is a no-op") {
    grpc::ClientContext ctx;
    CHECK(ctx.compression_algorithm() == GRPC_COMPRESS_NONE);
    ctx.set_compression_algorithm(GRPC_COMPRESS_GZIP);
    CHECK(ctx.compression_algorithm() == GRPC_COMPRESS_GZIP);
    ctx.set_compression_algorithm(GRPC_COMPRESS_DEFLATE);
    CHECK(ctx.compression_algorithm() == GRPC_COMPRESS_DEFLATE);
    ctx.set_initial_metadata_corked(true);
    ctx.set_initial_metadata_corked(false);
    CHECK_FALSE(ctx.wait_for_ready());
  }

  TEST_CASE("ClientContext additions do not change call behavior") {
    // A pre-cancelled call on a live channel still fails CANCELLED locally
    // with compression and corking set (both ignored).
    std::shared_ptr<grpc::Channel> channel = MakeIdleChannel();
    grpc::ClientContext ctx;
    ctx.set_compression_algorithm(GRPC_COMPRESS_GZIP);
    ctx.set_initial_metadata_corked(true);
    ctx.set_fail_fast(true);
    ctx.TryCancel();
    std::string response;
    const grpc::Status s =
        grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx, "req", &response);
    CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
    CHECK(ctx.egrpc_status_is_local());
  }

  TEST_CASE("ClientContext egrpc_status_is_local defaults to false") {
    grpc::ClientContext ctx;
    CHECK_FALSE(ctx.egrpc_status_is_local());
    // Unrelated setters must not flip it.
    ctx.set_wait_for_ready(true);
    ctx.TryCancel();
    CHECK_FALSE(ctx.egrpc_status_is_local());
  }

  TEST_CASE("ClientContext egrpc_initial_metadata_received defaults to false and is markable") {
    grpc::ClientContext ctx;
    CHECK_FALSE(ctx.egrpc_initial_metadata_received());
    grpc::internal::ClientContextAccess::MarkInitialMetadataReceived(nullptr);
    grpc::internal::ClientContextAccess::MarkInitialMetadataReceived(&ctx);
    CHECK(ctx.egrpc_initial_metadata_received());
  }

  TEST_CASE("Finish() without WaitForInitialMetadata marks valid initial metadata arrival") {
    auto completion = std::make_shared<egrpc::internal::CallCompletion>();
    egrpc::internal::CallState call(4 * 1024 * 1024, egrpc::internal::CallMode::kServerStreaming,
                                    completion, 16, 4 * 1024 * 1024);
    call.OnResponseHeaders({{":status", "200"}, {"content-type", "application/grpc"}},
                           /*end_stream=*/false);
    call.OnTrailers({{"grpc-status", "0"}});
    call.OnClose(0);

    grpc::ClientContext ctx;
    std::unique_ptr<grpc::internal::ClientStreamRaw> raw =
        grpc::internal::MakeClientStreamRawForCompletion(&ctx, completion, 4 * 1024 * 1024);
    const grpc::Status s = raw->Finish();
    CHECK(s.ok());
    CHECK(ctx.egrpc_initial_metadata_received());
  }

  TEST_CASE("ChannelArguments M6 keys use upstream channel-arg names") {
    CHECK(std::string(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS) ==
          "grpc.initial_reconnect_backoff_ms");
    CHECK(std::string(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS) == "grpc.min_reconnect_backoff_ms");
    CHECK(std::string(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS) == "grpc.max_reconnect_backoff_ms");
    CHECK(std::string(GRPC_ARG_KEEPALIVE_TIME_MS) == "grpc.keepalive_time_ms");
    CHECK(std::string(GRPC_ARG_KEEPALIVE_TIMEOUT_MS) == "grpc.keepalive_timeout_ms");
    CHECK(std::string(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS) ==
          "grpc.keepalive_permit_without_calls");
  }

  TEST_CASE("ChannelArguments SetInt stores M6 keys retrievable via egrpc_ints") {
    grpc::ChannelArguments args;
    CHECK(args.egrpc_ints().empty());

    args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 1000);
    args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 20000);
    args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 120000);
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 30000);
    args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);
    args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);

    const std::map<std::string, int>& ints = args.egrpc_ints();
    CHECK(ints.size() == 6u);
    CHECK(IntOr(args, GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, -1) == 1000);
    CHECK(IntOr(args, GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, -1) == 20000);
    CHECK(IntOr(args, GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, -1) == 120000);
    CHECK(IntOr(args, GRPC_ARG_KEEPALIVE_TIME_MS, -1) == 30000);
    CHECK(IntOr(args, GRPC_ARG_KEEPALIVE_TIMEOUT_MS, -1) == 10000);
    CHECK(IntOr(args, GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, -1) == 1);

    // Int args never leak into the string map.
    CHECK(args.egrpc_strings().empty());
  }

  TEST_CASE("ChannelArguments SetInt overwrites a previous value for the same key") {
    grpc::ChannelArguments args;
    args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 1);
    args.SetInt(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, 0);
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 5000);
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 7000);

    CHECK(args.egrpc_ints().size() == 2u);
    CHECK(IntOr(args, GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS, -1) == 0);
    CHECK(IntOr(args, GRPC_ARG_KEEPALIVE_TIME_MS, -1) == 7000);
    // Unset keys stay absent (CreateCustomChannel then keeps its defaults).
    CHECK(args.egrpc_ints().count(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS) == 0u);
  }

  TEST_CASE("pre-submission TryCancel: unary is CANCELLED with local origin") {
    std::shared_ptr<grpc::Channel> channel = MakeIdleChannel();
    REQUIRE(channel != nullptr);

    grpc::ClientContext ctx;
    ctx.TryCancel();
    CHECK_FALSE(ctx.egrpc_status_is_local());  // only a call outcome sets it

    std::string response = "untouched";
    const grpc::Status s = grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx,
                                                                "request-bytes", &response);
    CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
    CHECK_FALSE(s.ok());
    CHECK(ctx.egrpc_status_is_local());
    CHECK(response == "untouched");
    CHECK(ctx.GetServerTrailingMetadata().empty());

    // A repeated TryCancel after the call is a harmless no-op.
    ctx.TryCancel();
    CHECK(ctx.egrpc_status_is_local());
  }

  TEST_CASE("pre-submission TryCancel: server-streaming is CANCELLED with local origin") {
    std::shared_ptr<grpc::Channel> channel = MakeIdleChannel();
    REQUIRE(channel != nullptr);

    grpc::ClientContext ctx;
    ctx.TryCancel();

    std::unique_ptr<grpc::internal::ClientStreamRaw> raw =
        grpc::internal::StartServerStreamRaw(channel.get(), kStreamMethod, &ctx, "request-bytes");
    REQUIRE(raw != nullptr);
    raw->WaitForInitialMetadata();  // must not block on a never-started call
    CHECK_FALSE(ctx.egrpc_initial_metadata_received());

    std::string msg = "untouched";
    CHECK_FALSE(raw->ReadRaw(&msg));
    CHECK_FALSE(raw->ReadRaw(&msg));  // sticky EOF
    CHECK(msg == "untouched");

    const grpc::Status s = raw->Finish();
    CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
    CHECK(ctx.egrpc_status_is_local());
  }

  TEST_CASE("pre-submission TryCancel never resolves, connects, or leaves IDLE") {
    using egrpc::internal::ChannelImpl;
    auto resolves = std::make_shared<std::atomic<int>>(0);
    egrpc::internal::ChannelOptions opts;
    opts.resolve_fn = [resolves](const std::string&, uint16_t) {
      resolves->fetch_add(1);
      egrpc::internal::ResolveResult r;
      r.error = "mock resolver: must not be called";
      return r;
    };
    auto owned = std::make_unique<ChannelImpl>("127.0.0.1", 1, egrpc::internal::TlsConfig{}, opts);
    ChannelImpl* impl = owned.get();  // valid while `channel` lives
    std::shared_ptr<grpc::Channel> channel = grpc::Channel::FromImpl(std::move(owned));

    {
      grpc::ClientContext ctx;
      ctx.TryCancel();
      std::string response;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx, "req", &response);
      CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
      CHECK(ctx.egrpc_status_is_local());
    }
    {
      grpc::ClientContext ctx;
      ctx.TryCancel();
      auto raw = grpc::internal::StartServerStreamRaw(channel.get(), kStreamMethod, &ctx, "req");
      REQUIRE(raw != nullptr);
      const grpc::Status s = raw->Finish();
      CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
      CHECK(ctx.egrpc_status_is_local());
    }

    CHECK(impl->connect_attempts() == 0u);
    CHECK(impl->state() == ChannelImpl::ConnectivityState::kIdle);
    CHECK(impl->max_active_calls() == 0u);
    channel.reset();  // ~Channel shuts down and joins the EventThread
    CHECK(resolves->load() == 0);
  }

  TEST_CASE("ChannelArguments authority/override keys use upstream channel-arg names") {
    CHECK(std::string(GRPC_ARG_DEFAULT_AUTHORITY) == "grpc.default_authority");
    CHECK(std::string(GRPC_SSL_TARGET_NAME_OVERRIDE_ARG) == "grpc.ssl_target_name_override");
    grpc::ChannelArguments args;
    args.SetSslTargetNameOverride("foo.test.example");
    REQUIRE(args.egrpc_strings().count(GRPC_SSL_TARGET_NAME_OVERRIDE_ARG) == 1u);
    CHECK(args.egrpc_strings().at(GRPC_SSL_TARGET_NAME_OVERRIDE_ARG) == "foo.test.example");
  }

  TEST_CASE("CreateCustomChannel setup: defaults with no args") {
    egrpc::internal::ShimChannelSetup setup;
    const grpc::Status s = Setup(grpc::ChannelArguments(), &setup);
    REQUIRE(s.ok());
    CHECK(setup.host == "127.0.0.1");
    CHECK(setup.port == 1);
    const egrpc::internal::ChannelOptions defaults;
    CHECK(setup.options.max_receive_message_size == defaults.max_receive_message_size);
    CHECK(setup.options.max_send_message_size == defaults.max_send_message_size);
    CHECK(setup.options.default_authority.empty());
    CHECK(setup.options.user_agent_prefix.empty());
    CHECK(setup.tls.server_name_override.empty());
    CHECK(setup.tls.client_cert_chain_pem.empty());
    CHECK(setup.tls.client_key_pem.empty());
  }

  TEST_CASE("CreateCustomChannel setup: unsupported target is INVALID_ARGUMENT") {
    egrpc::internal::ShimChannelSetup setup;
    const grpc::Status s =
        Setup(grpc::ChannelArguments(), &setup, DefaultSsl(), "unix:///tmp/socket");
    CHECK(s.error_code() == grpc::StatusCode::INVALID_ARGUMENT);
  }

  TEST_CASE("CreateCustomChannel setup: in-memory mTLS identity maps into TlsConfig") {
    grpc::SslCredentialsOptions ssl;
    ssl.pem_root_certs = "ROOTS";
    ssl.pem_cert_chain = "CHAIN";
    ssl.pem_private_key = "KEY";
    egrpc::internal::ShimChannelSetup setup;
    const grpc::Status s = Setup(grpc::ChannelArguments(), &setup, grpc::SslCredentials(ssl));
    REQUIRE(s.ok());
    CHECK(setup.tls.ca_bundle_pem == "ROOTS");
    CHECK(setup.tls.client_cert_chain_pem == "CHAIN");
    CHECK(setup.tls.client_key_pem == "KEY");
    CHECK(setup.tls.client_cert_path.empty());
    CHECK(setup.tls.client_key_path.empty());
  }

  TEST_CASE("CreateCustomChannel setup: half an mTLS identity is INVALID_ARGUMENT") {
    egrpc::internal::ShimChannelSetup setup;
    grpc::SslCredentialsOptions only_key;
    only_key.pem_private_key = "KEY";
    CHECK(Setup(grpc::ChannelArguments(), &setup, grpc::SslCredentials(only_key)).error_code() ==
          grpc::StatusCode::INVALID_ARGUMENT);
    grpc::SslCredentialsOptions only_chain;
    only_chain.pem_cert_chain = "CHAIN";
    CHECK(Setup(grpc::ChannelArguments(), &setup, grpc::SslCredentials(only_chain)).error_code() ==
          grpc::StatusCode::INVALID_ARGUMENT);
  }

  TEST_CASE("CreateCustomChannel with in-memory mTLS is not a lame channel") {
    grpc::SslCredentialsOptions ssl;
    ssl.pem_cert_chain = "CHAIN";
    ssl.pem_private_key = "KEY";
    auto channel = grpc::CreateChannel("127.0.0.1:1", grpc::SslCredentials(ssl));
    REQUIRE(channel != nullptr);
    // A live channel: a pre-cancelled call fails CANCELLED (not a lame status).
    grpc::ClientContext ctx;
    ctx.TryCancel();
    std::string response;
    const grpc::Status s =
        grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx, "req", &response);
    CHECK(s.error_code() == grpc::StatusCode::CANCELLED);
  }

  TEST_CASE("CreateCustomChannel setup: max message sizes honor 0 and keep -1 defaults") {
    const egrpc::internal::ChannelOptions defaults;
    {
      grpc::ChannelArguments args;
      args.SetMaxReceiveMessageSize(0);
      args.SetMaxSendMessageSize(0);
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.max_receive_message_size == 0u);
      CHECK(setup.options.max_send_message_size == 0u);
    }
    {
      grpc::ChannelArguments args;
      args.SetMaxReceiveMessageSize(-1);
      args.SetMaxSendMessageSize(-1);
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.max_receive_message_size == defaults.max_receive_message_size);
      CHECK(setup.options.max_send_message_size == std::numeric_limits<size_t>::max());
    }
    {
      grpc::ChannelArguments args;
      args.SetMaxReceiveMessageSize(1234);
      args.SetMaxSendMessageSize(5678);
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.max_receive_message_size == 1234u);
      CHECK(setup.options.max_send_message_size == 5678u);
    }
  }

  TEST_CASE("CreateCustomChannel setup: primary user-agent is validated") {
    {
      grpc::ChannelArguments args;
      args.SetUserAgentPrefix("my-app/1.0");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.user_agent_prefix == "my-app/1.0");
    }
    for (const char* bad : {"evil\r\nx-injected: 1", "tab\there", "del\x7f"}) {
      grpc::ChannelArguments args;
      args.SetUserAgentPrefix(bad);
      egrpc::internal::ShimChannelSetup setup;
      const grpc::Status s = Setup(args, &setup);
      CHECK(s.error_code() == grpc::StatusCode::INVALID_ARGUMENT);
      CHECK(s.error_message().find("control characters") != std::string::npos);
    }
  }

  TEST_CASE(
      "CreateCustomChannel with a control-char user-agent is a lame INVALID_ARGUMENT channel") {
    grpc::ChannelArguments args;
    args.SetUserAgentPrefix("bad\nagent");
    auto channel = grpc::CreateCustomChannel("127.0.0.1:1", DefaultSsl(), args);
    REQUIRE(channel != nullptr);
    grpc::ClientContext ctx;
    std::string response;
    const grpc::Status s =
        grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx, "req", &response);
    CHECK(s.error_code() == grpc::StatusCode::INVALID_ARGUMENT);
    CHECK(ctx.egrpc_status_is_local());
  }

  TEST_CASE("CreateCustomChannel setup: SSL target name override and default authority") {
    {
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("foo.test.example");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.tls.server_name_override == "foo.test.example");
      // Upstream: the override doubles as the default :authority.
      CHECK(setup.options.default_authority == "foo.test.example");
    }
    {
      grpc::ChannelArguments args;
      args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example:8443");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      // Upstream: the default authority's host is also the TLS name.
      CHECK(setup.tls.server_name_override == "api.example");
      CHECK(setup.options.default_authority == "api.example:8443");
    }
    {
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("foo.test.example");
      args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example:8443");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.tls.server_name_override == "foo.test.example");
      CHECK(setup.options.default_authority == "api.example:8443");
    }
    {
      grpc::ChannelArguments args;
      args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "bad\r\nauthority");
      egrpc::internal::ShimChannelSetup setup;
      CHECK(Setup(args, &setup).error_code() == grpc::StatusCode::INVALID_ARGUMENT);
    }
    {
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("bad\nname");
      egrpc::internal::ShimChannelSetup setup;
      CHECK(Setup(args, &setup).error_code() == grpc::StatusCode::INVALID_ARGUMENT);
    }
  }

  TEST_CASE("CreateCustomChannel setup: empty SSL target name override is ignored") {
    {
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.tls.server_name_override.empty());
      CHECK(setup.options.default_authority.empty());
    }
    {
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("");
      args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example:8443");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      // The default authority's host stays the TLS name.
      CHECK(setup.tls.server_name_override == "api.example");
      CHECK(setup.options.default_authority == "api.example:8443");
    }
  }

  TEST_CASE("CreateCustomChannel setup: port-only SSL target name override is ignored") {
    for (const char* port_only : {":443", ":8443"}) {
      CAPTURE(port_only);
      {
        grpc::ChannelArguments args;
        args.SetSslTargetNameOverride(port_only);
        egrpc::internal::ShimChannelSetup setup;
        REQUIRE(Setup(args, &setup).ok());
        CHECK(setup.tls.server_name_override.empty());
        CHECK(setup.options.default_authority.empty());
        CHECK(setup.options.ssl_override_target_name.empty());
      }
      {
        grpc::ChannelArguments args;
        args.SetSslTargetNameOverride(port_only);
        args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example:8443");
        egrpc::internal::ShimChannelSetup setup;
        REQUIRE(Setup(args, &setup).ok());
        // As if unset: the default authority's host stays the TLS name.
        CHECK(setup.tls.server_name_override == "api.example");
        CHECK(setup.options.default_authority == "api.example:8443");
        CHECK(setup.options.ssl_override_target_name.empty());
      }
    }
  }

  TEST_CASE("CreateCustomChannel setup: original target name admitted per call under override") {
    {
      // Override only: upstream's default authority is the override, so the
      // security connector target name is the override's host.
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("foo.test.example:8443");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.ssl_override_target_name == "foo.test.example");
    }
    {
      // Override + default authority: the default authority's host.
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride("foo.test.example");
      args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example:8443");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.ssl_override_target_name == "api.example");
    }
    {
      // No override: no exception, even with a default authority.
      grpc::ChannelArguments args;
      args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, "api.example:8443");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.ssl_override_target_name.empty());
    }
    {
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(grpc::ChannelArguments(), &setup).ok());
      CHECK(setup.options.ssl_override_target_name.empty());
    }
  }

  TEST_CASE("CreateCustomChannel setup: SSL target name override drops :port and brackets") {
    const struct {
      const char* override_name;
      const char* tls_name;
    } cases[] = {
        {"foo.test.example:8443", "foo.test.example"},
        {"[::1]:443", "::1"},
        {"[::1]", "::1"},
        {"foo.test.example", "foo.test.example"},
    };
    for (const auto& c : cases) {
      CAPTURE(c.override_name);
      grpc::ChannelArguments args;
      args.SetSslTargetNameOverride(c.override_name);
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.tls.server_name_override == c.tls_name);
      // Upstream: the override is the default :authority verbatim.
      CHECK(setup.options.default_authority == c.override_name);
    }
  }

  TEST_CASE("ChannelArguments: primary user-agent and client idle timeout use upstream names") {
    CHECK(std::string(GRPC_ARG_PRIMARY_USER_AGENT_STRING) == "grpc.primary_user_agent");
    CHECK(std::string(GRPC_ARG_PRIMARY_USER_AGENT) == GRPC_ARG_PRIMARY_USER_AGENT_STRING);
    CHECK(std::string(GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS) == "grpc.client_idle_timeout_ms");
    grpc::ChannelArguments args;
    args.SetUserAgentPrefix("my-app/1.0");
    REQUIRE(args.egrpc_strings().count(GRPC_ARG_PRIMARY_USER_AGENT_STRING) == 1u);
    CHECK(args.egrpc_strings().at(GRPC_ARG_PRIMARY_USER_AGENT_STRING) == "my-app/1.0");
  }

  TEST_CASE("CreateCustomChannel setup: user-agent set via the raw upstream key") {
    grpc::ChannelArguments args;
    args.SetString(GRPC_ARG_PRIMARY_USER_AGENT_STRING, "raw-key/2.0");
    egrpc::internal::ShimChannelSetup setup;
    REQUIRE(Setup(args, &setup).ok());
    CHECK(setup.options.user_agent_prefix == "raw-key/2.0");
  }

  TEST_CASE("ChannelArguments SetUserAgentPrefix prepends to an existing user-agent") {
    const auto user_agent = [](const grpc::ChannelArguments& a) {
      const auto& s = a.egrpc_strings();
      const auto it = s.find(GRPC_ARG_PRIMARY_USER_AGENT_STRING);
      return it == s.end() ? std::string("<unset>") : it->second;
    };
    SUBCASE("prefix, then another prefix") {
      grpc::ChannelArguments args;
      args.SetUserAgentPrefix("old/1.0");
      args.SetUserAgentPrefix("new/2.0");
      CHECK(user_agent(args) == "new/2.0 old/1.0");
    }
    SUBCASE("raw key, then a prefix") {
      grpc::ChannelArguments args;
      args.SetString(GRPC_ARG_PRIMARY_USER_AGENT_STRING, "raw/1.0");
      args.SetUserAgentPrefix("app/3");
      CHECK(user_agent(args) == "app/3 raw/1.0");
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.user_agent_prefix == "app/3 raw/1.0");
    }
    SUBCASE("an empty prefix is a no-op") {
      grpc::ChannelArguments args;
      args.SetUserAgentPrefix("");
      CHECK(user_agent(args) == "<unset>");
      args.SetUserAgentPrefix("old/1.0");
      args.SetUserAgentPrefix("");
      CHECK(user_agent(args) == "old/1.0");
    }
    SUBCASE("an existing empty user-agent is replaced, not prefixed") {
      grpc::ChannelArguments args;
      args.SetString(GRPC_ARG_PRIMARY_USER_AGENT_STRING, "");
      args.SetUserAgentPrefix("app/3");
      CHECK(user_agent(args) == "app/3");
    }
  }

  TEST_CASE("CreateCustomChannel setup: GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS") {
    using std::chrono::milliseconds;
    {
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(grpc::ChannelArguments(), &setup).ok());
      CHECK(setup.options.client_idle_timeout == milliseconds(30 * 60 * 1000));
    }
    const struct {
      int value;
      milliseconds want;
    } cases[] = {
        {1, milliseconds(1)},
        {5000, milliseconds(5000)},
        {std::numeric_limits<int>::max() - 1, milliseconds(std::numeric_limits<int>::max() - 1)},
        // INT_MAX is upstream's "infinite"; <= 0 also disables.
        {std::numeric_limits<int>::max(), milliseconds(0)},
        {0, milliseconds(0)},
        {-1, milliseconds(0)},
        {std::numeric_limits<int>::min(), milliseconds(0)},
    };
    for (const auto& c : cases) {
      CAPTURE(c.value);
      grpc::ChannelArguments args;
      args.SetInt(GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS, c.value);
      egrpc::internal::ShimChannelSetup setup;
      REQUIRE(Setup(args, &setup).ok());
      CHECK(setup.options.client_idle_timeout == c.want);
    }
  }

  TEST_CASE("channel_arg_names.h carries upstream's keys") {
    CHECK(std::string(GRPC_ARG_LB_POLICY_NAME) == "grpc.lb_policy_name");
    CHECK(std::string(GRPC_ARG_SERVICE_CONFIG) == "grpc.service_config");
    CHECK(std::string(GRPC_ARG_ENABLE_RETRIES) == "grpc.enable_retries");
    CHECK(std::string(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA) ==
          "grpc.http2.max_pings_without_data");
    CHECK(std::string(GRPC_ARG_SECONDARY_USER_AGENT_STRING) == "grpc.secondary_user_agent");
    CHECK(std::string(GRPC_ARG_MAX_MESSAGE_LENGTH) == GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH);
    CHECK(std::string(GRPC_SSL_SESSION_CACHE_ARG) == "grpc.ssl_session_cache");
    CHECK(GRPC_TCP_DEFAULT_READ_SLICE_SIZE == 8192);
  }

  TEST_CASE("compression_types.h matches upstream values") {
    CHECK(static_cast<int>(GRPC_COMPRESS_NONE) == 0);
    CHECK(static_cast<int>(GRPC_COMPRESS_DEFLATE) == 1);
    CHECK(static_cast<int>(GRPC_COMPRESS_GZIP) == 2);
    CHECK(static_cast<int>(GRPC_COMPRESS_ALGORITHMS_COUNT) == 3);
    CHECK(std::string(GRPC_COMPRESSION_CHANNEL_DEFAULT_ALGORITHM) ==
          "grpc.default_compression_algorithm");
  }

  TEST_CASE("ChannelArguments LB policy, service config, compression: stored and ignored") {
    grpc::ChannelArguments args;
    args.SetLoadBalancingPolicyName("round_robin");
    args.SetServiceConfigJSON(R"({"loadBalancingConfig":[{"round_robin":{}}]})");
    args.SetCompressionAlgorithm(GRPC_COMPRESS_GZIP);
    REQUIRE(args.egrpc_strings().count(GRPC_ARG_LB_POLICY_NAME) == 1u);
    CHECK(args.egrpc_strings().at(GRPC_ARG_LB_POLICY_NAME) == "round_robin");
    REQUIRE(args.egrpc_strings().count(GRPC_ARG_SERVICE_CONFIG) == 1u);
    CHECK(args.egrpc_strings().at(GRPC_ARG_SERVICE_CONFIG) ==
          R"({"loadBalancingConfig":[{"round_robin":{}}]})");
    CHECK(IntOr(args, GRPC_COMPRESSION_CHANNEL_DEFAULT_ALGORITHM, -1) ==
          static_cast<int>(GRPC_COMPRESS_GZIP));

    egrpc::internal::ShimChannelSetup setup;
    REQUIRE(Setup(args, &setup).ok());
    const egrpc::internal::ChannelOptions defaults;
    CHECK(setup.options.default_authority.empty());
    CHECK(setup.options.user_agent_prefix.empty());
    CHECK(setup.options.max_receive_message_size == defaults.max_receive_message_size);
    CHECK(setup.options.max_send_message_size == defaults.max_send_message_size);

    // The live channel still reports egrpc's fixed policy / empty config.
    auto channel = grpc::CreateCustomChannel("127.0.0.1:1", DefaultSsl(), args);
    REQUIRE(channel != nullptr);
    CHECK(channel->GetLoadBalancingPolicyName() == "pick_first");
    CHECK(channel->GetServiceConfigJSON().empty());
  }

  TEST_CASE("grpc::Version names the mirrored upstream version") {
    CHECK(grpc::Version() == "1.85.4-egrpc-0.1.0");
  }

  TEST_CASE("ClientContext peer() and debug_error_string() start empty") {
    grpc::ClientContext ctx;
    CHECK(ctx.peer().empty());
    CHECK(ctx.debug_error_string().empty());
  }

  TEST_CASE("ClientContext peer(): empty on lame channels, the target when never connected") {
    {
      // Lame channel.
      auto channel = grpc::CreateChannel("bad host:443", DefaultSsl());
      grpc::ClientContext ctx;
      std::string response;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx, "req", &response);
      CHECK(s.error_code() == grpc::StatusCode::INVALID_ARGUMENT);
      CHECK(ctx.peer().empty());
      CHECK(ctx.debug_error_string().empty());
    }
    struct Case {
      const char* host;
      const char* want_peer;
    };
    // Nothing listens on port 1: each call fails UNAVAILABLE without
    // reaching a connection, so peer() falls back to the channel target
    // (IPv6 bracketed), as upstream.
    const Case cases[] = {{"127.0.0.1", "127.0.0.1:1"}, {"::1", "[::1]:1"}};
    for (const Case& c : cases) {
      CAPTURE(c.host);
      egrpc::internal::ChannelOptions opts;
      opts.connect_timeout = std::chrono::milliseconds(500);
      auto channel = grpc::Channel::FromImpl(std::make_unique<egrpc::internal::ChannelImpl>(
          c.host, 1, egrpc::internal::TlsConfig{}, opts));
      grpc::ClientContext ctx;
      std::string response;
      const grpc::Status s =
          grpc::internal::BlockingUnaryCallRaw(channel.get(), kUnaryMethod, &ctx, "req", &response);
      CHECK(s.error_code() == grpc::StatusCode::UNAVAILABLE);
      CHECK(ctx.peer() == c.want_peer);

      grpc::ClientContext sctx;
      auto raw = grpc::internal::StartServerStreamRaw(channel.get(), kStreamMethod, &sctx, "req");
      REQUIRE(raw != nullptr);
      std::string msg;
      CHECK_FALSE(raw->ReadRaw(&msg));
      CHECK(raw->Finish().error_code() == grpc::StatusCode::UNAVAILABLE);
      CHECK(sctx.peer() == c.want_peer);
    }
  }

  TEST_CASE("ParseChannelTarget accepts well-formed targets") {
    struct Case {
      const char* target;
      const char* host;
      uint16_t port;
    };
    const Case cases[] = {
        {"localhost", "localhost", 443},
        {"localhost:50051", "localhost", 50051},
        {"dns:///api.example.com:8443", "api.example.com", 8443},
        {"[::1]", "::1", 443},
        {"[::1]:50051", "::1", 50051},
        {"127.0.0.1:1", "127.0.0.1", 1},
        {"localhost.:443", "localhost.", 443},
        // An empty port after ':' is the default port, as upstream.
        {"localhost:", "localhost", 443},
        {"[::1]:", "::1", 443},
        {"dns:///localhost:", "localhost", 443},
    };
    for (const Case& c : cases) {
      CAPTURE(c.target);
      std::string host;
      uint16_t port = 0;
      REQUIRE(egrpc::internal::ParseChannelTarget(c.target, &host, &port));
      CHECK(host == c.host);
      CHECK(port == c.port);
    }
  }

  TEST_CASE("ParseChannelTarget rejects malformed hosts and ports") {
    const std::string cases[] = {
        "local host:443",
        " localhost:443",
        "localhost :443",
        "bad\thost:443",
        "bad\nhost",
        std::string("bad\x01host:443"),
        "bad\x7fhost",
        "a/b:443",
        "localhost/:443",
        "[::1/128]:443",
        // Brackets must hold an IPv6 literal (upstream SplitHostPort).
        "[localhost]:443",
        "[localhost]",
        "[127.0.0.1]:443",
        "dns:///[localhost]:443",
        "[::1]garbage",
        "[::1",
        "[]:443",
        ":443",
        "localhost:0",
        "localhost:65536",
        "localhost:44x",
        "::1",
        "unix:///tmp/socket",
        "ipv4:127.0.0.1:443",
        "",
    };
    for (const std::string& target : cases) {
      CAPTURE(target);
      std::string host;
      uint16_t port = 0;
      CHECK_FALSE(egrpc::internal::ParseChannelTarget(target, &host, &port));
      egrpc::internal::ShimChannelSetup setup;
      const grpc::Status s = Setup(grpc::ChannelArguments(), &setup, DefaultSsl(), target);
      CHECK(s.error_code() == grpc::StatusCode::INVALID_ARGUMENT);
    }
  }
}  // TEST_SUITE("shim_args")
