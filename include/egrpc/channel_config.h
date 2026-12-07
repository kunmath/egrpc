// egrpc native channel configuration API (design §4.6).
//
// egrpc::ChannelConfig exposes every egrpc channel knob with its spec default;
// egrpc::CreateChannel builds a grpc::Channel usable with unmodified
// generated stubs. TLS-only (v0.1).
#pragma once

#include <grpcpp/channel.h>
#include <grpcpp/security/credentials.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>

namespace egrpc {

struct ChannelConfig {
  // Upper bound (1 year) accepted by Validate() for every duration field.
  // Keeps internal nanosecond/steady_clock arithmetic (jitter, doubling,
  // now() + duration) far below int64_t overflow.
  static constexpr std::chrono::milliseconds kMaxDuration{365LL * 24 * 60 * 60 * 1000};

  // --- TLS -----------------------------------------------------------------
  // Root CA bundle: file path, or inline PEM (wins when both are set). When
  // neither is set, the system default trust store is used.
  std::string ca_bundle_path;
  std::string ca_bundle_pem;
  // Optional mTLS client identity (PEM file paths; both or neither).
  std::string client_cert_path;
  std::string client_key_path;
  // TEST RIGS ONLY: skips certificate chain and hostname verification.
  bool insecure_skip_verify_for_testing_only = false;

  // --- HTTP/2 & keepalive (§4.2, §5.2) -------------------------------------
  uint32_t max_concurrent_streams = 8;
  std::chrono::milliseconds keepalive_time{300000};
  std::chrono::milliseconds keepalive_timeout{20000};
  // Off by default, like upstream clients: a default upstream server permits
  // pings without active calls only every 2 h and answers more frequent ones
  // with GOAWAY(too_many_pings). Enable only if the server opts in (§5.2).
  bool keepalive_permit_without_calls = false;

  // --- Backoff & timeouts (§4.2, §5.3, §5.7) -------------------------------
  // Per-attempt connect deadline (unified with gRPC's MIN_CONNECT_TIMEOUT).
  std::chrono::milliseconds connect_timeout{20000};
  std::chrono::milliseconds initial_reconnect_backoff{1000};
  double reconnect_backoff_multiplier = 1.6;
  std::chrono::milliseconds max_reconnect_backoff{120000};
  double reconnect_backoff_jitter = 0.2;
  // Backoff resets only after a connection has held READY this long.
  // Also caps the anti-flap window: a connection lost without carrying a call
  // within min(this, 1 s) of READY counts as a failed attempt.
  std::chrono::milliseconds ready_stability_threshold{60000};
  // Bound on draining streams after GOAWAY before the connection is replaced.
  std::chrono::milliseconds goaway_drain_timeout{5000};
  // Total budget for channel shutdown.
  std::chrono::milliseconds shutdown_timeout{5000};
  // Close the connection (GOAWAY) after this long with no calls; the channel
  // goes IDLE and reconnects on the next call (upstream
  // GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS). 0 disables.
  std::chrono::milliseconds client_idle_timeout{30 * 60 * 1000};

  // --- Message & queue bounds (§4.3, §5.4) ---------------------------------
  size_t max_receive_message_size = 4 * 1024 * 1024;
  size_t max_send_message_size = std::numeric_limits<size_t>::max();
  size_t stream_window_slack = 64 * 1024;
  size_t max_queued_messages = 16;
  // 0 defaults to the derived stream window.
  size_t max_queued_bytes = 0;

  // --- Thread & identity (§3, §5.1) ----------------------------------------
  // EventThread stack size; 0 = platform default.
  size_t event_thread_stack_size = 128 * 1024;
  // Prepended to the built-in user-agent. Must not contain ASCII control
  // characters (0x00-0x1f, 0x7f).
  std::string user_agent_prefix;

  // --- Extended TLS / authority / auth (appended to preserve aggregate order) --
  // Optional in-memory mTLS client identity (PEM buffers; both or neither, and
  // cannot be mixed with client_cert_path / client_key_path).
  std::string client_cert_pem;
  std::string client_key_pem;
  // Optional overrides matching GRPC_ARG_DEFAULT_AUTHORITY and
  // GRPC_SSL_TARGET_NAME_OVERRIDE_ARG. Must not contain ASCII control
  // characters.
  std::string default_authority;
  std::string ssl_target_name_override;
  // Optional channel-level call credentials (e.g. AccessTokenCredentials or
  // MetadataCredentialsFromPlugin), applied to every RPC on the channel.
  std::shared_ptr<grpc::CallCredentials> call_credentials;

  // Named profile for cellular links (§5.2): keepalive_time = 60 s,
  // keepalive_timeout = 20 s, keepalive_permit_without_calls = true,
  // client_idle_timeout = 0 (disabled: the idle pings exist to keep the
  // connection up); every other field keeps its default.
  //
  // Server-side requirements: the upstream gRPC server must be configured
  // with GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS <= 60000 and
  // GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS = 1. Otherwise the server treats
  // the pings as abusive and sends GOAWAY(ENHANCE_YOUR_CALM, "too_many_pings"),
  // after which egrpc doubles keepalive_time for subsequent connections.
  static ChannelConfig CellularProfile();

  // Returns true when the configuration is usable. Every duration field must
  // be <= kMaxDuration. On failure, returns false
  // and (if `error` is non-null) stores a human-readable reason.
  bool Validate(std::string* error = nullptr) const;
};

// Creates a TLS channel to `target` ("host", "host:port", "dns:///host:port",
// or bracketed IPv6 "[addr]:port"; default port 443). An invalid config or
// target yields a non-null lame channel whose calls fail with
// INVALID_ARGUMENT.
std::shared_ptr<grpc::Channel> CreateChannel(const std::string& target,
                                             const ChannelConfig& config = ChannelConfig());

}  // namespace egrpc
