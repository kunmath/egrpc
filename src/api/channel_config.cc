// egrpc native API — ChannelConfig presets/validation and egrpc::CreateChannel
// (design §4.6).

#include "egrpc/channel_config.h"

#include <cmath>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "api/channel_config_internal.h"
#include "api/target_parse.h"
#include "core/channel_impl.h"

namespace egrpc {
namespace {

bool Fail(std::string* error, const char* message) {
  if (error != nullptr) *error = message;
  return false;
}

bool HasControlChar(const std::string& s) {
  for (const char c : s) {
    const auto u = static_cast<unsigned char>(c);
    if (u < 0x20 || u == 0x7f) return true;
  }
  return false;
}

}  // namespace

ChannelConfig ChannelConfig::CellularProfile() {
  ChannelConfig config;
  config.keepalive_time = std::chrono::seconds(60);
  config.keepalive_timeout = std::chrono::seconds(20);
  config.keepalive_permit_without_calls = true;
  // The point of idle pings is a long-lived connection through NAT; the
  // client idle timeout would close it anyway, so it is off here.
  config.client_idle_timeout = std::chrono::milliseconds(0);
  return config;
}

bool ChannelConfig::Validate(std::string* error) const {
  using std::chrono::milliseconds;
  const bool have_paths = !client_cert_path.empty() || !client_key_path.empty();
  const bool have_pem = !client_cert_pem.empty() || !client_key_pem.empty();
  if (have_paths && have_pem) {
    return Fail(error,
                "mTLS client identity must be given either as file paths or as in-memory PEM, not "
                "both");
  }
  if (client_cert_path.empty() != client_key_path.empty()) {
    return Fail(error, "client_cert_path and client_key_path must be set together");
  }
  if (client_cert_pem.empty() != client_key_pem.empty()) {
    return Fail(error, "client_cert_pem and client_key_pem must be set together");
  }
  if (HasControlChar(default_authority)) {
    return Fail(error, "default_authority must not contain ASCII control characters");
  }
  if (HasControlChar(ssl_target_name_override)) {
    return Fail(error, "ssl_target_name_override must not contain ASCII control characters");
  }
  if (!ssl_target_name_override.empty() && ssl_target_name_override[0] == '[' &&
      internal::AuthorityHost(ssl_target_name_override).empty()) {
    return Fail(error, "ssl_target_name_override has a malformed bracketed host");
  }
  if (max_concurrent_streams == 0) return Fail(error, "max_concurrent_streams must be > 0");
  if (keepalive_time <= milliseconds(0)) return Fail(error, "keepalive_time must be > 0");
  if (keepalive_timeout <= milliseconds(0)) return Fail(error, "keepalive_timeout must be > 0");
  if (connect_timeout <= milliseconds(0)) return Fail(error, "connect_timeout must be > 0");
  if (initial_reconnect_backoff <= milliseconds(0)) {
    return Fail(error, "initial_reconnect_backoff must be > 0");
  }
  if (max_reconnect_backoff < initial_reconnect_backoff) {
    return Fail(error, "max_reconnect_backoff must be >= initial_reconnect_backoff");
  }
  if (!std::isfinite(reconnect_backoff_multiplier) || reconnect_backoff_multiplier < 1.0) {
    return Fail(error, "reconnect_backoff_multiplier must be finite and >= 1.0");
  }
  if (!std::isfinite(reconnect_backoff_jitter) || reconnect_backoff_jitter < 0.0 ||
      reconnect_backoff_jitter > 1.0) {
    return Fail(error, "reconnect_backoff_jitter must be within [0.0, 1.0]");
  }
  if (ready_stability_threshold < milliseconds(0)) {
    return Fail(error, "ready_stability_threshold must be >= 0");
  }
  if (goaway_drain_timeout < milliseconds(0)) {
    return Fail(error, "goaway_drain_timeout must be >= 0");
  }
  if (shutdown_timeout < milliseconds(0)) return Fail(error, "shutdown_timeout must be >= 0");
  if (client_idle_timeout < milliseconds(0)) {
    return Fail(error, "client_idle_timeout must be >= 0");
  }
  const struct {
    milliseconds value;
    const char* message;
  } durations[] = {
      {keepalive_time, "keepalive_time must be <= ChannelConfig::kMaxDuration"},
      {keepalive_timeout, "keepalive_timeout must be <= ChannelConfig::kMaxDuration"},
      {connect_timeout, "connect_timeout must be <= ChannelConfig::kMaxDuration"},
      {initial_reconnect_backoff,
       "initial_reconnect_backoff must be <= ChannelConfig::kMaxDuration"},
      {max_reconnect_backoff, "max_reconnect_backoff must be <= ChannelConfig::kMaxDuration"},
      {ready_stability_threshold,
       "ready_stability_threshold must be <= ChannelConfig::kMaxDuration"},
      {goaway_drain_timeout, "goaway_drain_timeout must be <= ChannelConfig::kMaxDuration"},
      {shutdown_timeout, "shutdown_timeout must be <= ChannelConfig::kMaxDuration"},
      {client_idle_timeout, "client_idle_timeout must be <= ChannelConfig::kMaxDuration"},
  };
  for (const auto& d : durations) {
    if (d.value > kMaxDuration) return Fail(error, d.message);
  }
  if (max_receive_message_size == 0) return Fail(error, "max_receive_message_size must be > 0");
  if (max_send_message_size == 0) return Fail(error, "max_send_message_size must be > 0");
  if (max_queued_messages == 0) return Fail(error, "max_queued_messages must be > 0");
  for (const char c : user_agent_prefix) {
    const auto u = static_cast<unsigned char>(c);
    if (u < 0x20 || u == 0x7f) {
      return Fail(error, "user_agent_prefix must not contain ASCII control characters");
    }
  }
  return true;
}

namespace internal {

ChannelOptions ChannelOptionsFromConfig(const ChannelConfig& config) {
  ChannelOptions options;
  options.http2.max_concurrent_streams = config.max_concurrent_streams;
  options.http2.keepalive_time = config.keepalive_time;
  options.http2.keepalive_timeout = config.keepalive_timeout;
  options.http2.keepalive_permit_without_calls = config.keepalive_permit_without_calls;
  options.max_receive_message_size = config.max_receive_message_size;
  options.max_send_message_size = config.max_send_message_size;
  options.stream_window_slack = config.stream_window_slack;
  options.max_queued_messages = config.max_queued_messages;
  options.max_queued_bytes = config.max_queued_bytes;
  options.connect_timeout = config.connect_timeout;
  options.initial_reconnect_backoff = config.initial_reconnect_backoff;
  options.reconnect_backoff_multiplier = config.reconnect_backoff_multiplier;
  options.max_reconnect_backoff = config.max_reconnect_backoff;
  options.reconnect_backoff_jitter = config.reconnect_backoff_jitter;
  options.ready_stability_threshold = config.ready_stability_threshold;
  options.goaway_drain_timeout = config.goaway_drain_timeout;
  options.shutdown_timeout = config.shutdown_timeout;
  options.client_idle_timeout = config.client_idle_timeout;
  options.event_thread_stack_size = config.event_thread_stack_size;
  options.user_agent_prefix = config.user_agent_prefix;
  return options;
}

}  // namespace internal

std::shared_ptr<grpc::Channel> CreateChannel(const std::string& target,
                                             const ChannelConfig& config) {
  std::string error;
  if (!config.Validate(&error)) {
    return grpc::Channel::Lame(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "invalid ChannelConfig: " + error));
  }
  std::string host;
  uint16_t port = 0;
  if (!internal::ParseChannelTarget(target, &host, &port)) {
    return grpc::Channel::Lame(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "unsupported channel target: " + target));
  }

  internal::TlsConfig tls;
  tls.ca_bundle_path = config.ca_bundle_path;
  tls.ca_bundle_pem = config.ca_bundle_pem;
  tls.client_cert_path = config.client_cert_path;
  tls.client_key_path = config.client_key_path;
  tls.client_cert_chain_pem = config.client_cert_pem;
  tls.client_key_pem = config.client_key_pem;
  tls.insecure_skip_verify_for_testing_only = config.insecure_skip_verify_for_testing_only;

  internal::ChannelOptions options = internal::ChannelOptionsFromConfig(config);

  // Mirror CreateCustomChannel's authority & TLS-name override semantics:
  // ssl_target_name_override wins for TLS SNI/verification and also becomes the
  // default :authority when default_authority is unset.
  const std::string override_host = internal::AuthorityHost(config.ssl_target_name_override);
  const bool has_override = !override_host.empty();
  if (has_override) {
    tls.server_name_override = override_host;
    options.ssl_override_target_name = internal::AuthorityHost(
        !config.default_authority.empty() ? config.default_authority
                                          : config.ssl_target_name_override);
  } else if (!config.default_authority.empty()) {
    tls.server_name_override = internal::AuthorityHost(config.default_authority);
  }
  if (!config.default_authority.empty()) {
    options.default_authority = config.default_authority;
  } else if (has_override) {
    options.default_authority = config.ssl_target_name_override;
  }

  return grpc::Channel::FromImpl(
      std::make_unique<internal::ChannelImpl>(host, port, std::move(tls), std::move(options)),
      config.call_credentials);
}

}  // namespace egrpc
