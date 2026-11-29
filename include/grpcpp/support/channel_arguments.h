// egrpc grpcpp shim — grpc::ChannelArguments (design §4.5): accept-and-
// ignore unknown args; CreateCustomChannel honors the keepalive args
// (§5.2), the reconnect backoff args (§5.3), the max message sizes, the
// primary user-agent prefix, the client idle timeout, the default authority,
// and the SSL target name override. The
// GRPC_ARG_* names are upstream's channel-arg keys (normally from
// grpc/impl/channel_arg_names.h), defined here so user code compiles
// unchanged.
#pragma once

#include <map>
#include <string>

#ifndef GRPC_ARG_KEEPALIVE_TIME_MS
#define GRPC_ARG_KEEPALIVE_TIME_MS "grpc.keepalive_time_ms"
#endif
#ifndef GRPC_ARG_KEEPALIVE_TIMEOUT_MS
#define GRPC_ARG_KEEPALIVE_TIMEOUT_MS "grpc.keepalive_timeout_ms"
#endif
#ifndef GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS
#define GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS "grpc.keepalive_permit_without_calls"
#endif
#ifndef GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS
#define GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS "grpc.initial_reconnect_backoff_ms"
#endif
#ifndef GRPC_ARG_MIN_RECONNECT_BACKOFF_MS
#define GRPC_ARG_MIN_RECONNECT_BACKOFF_MS "grpc.min_reconnect_backoff_ms"
#endif
#ifndef GRPC_ARG_MAX_RECONNECT_BACKOFF_MS
#define GRPC_ARG_MAX_RECONNECT_BACKOFF_MS "grpc.max_reconnect_backoff_ms"
#endif
#ifndef GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH
#define GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH "grpc.max_receive_message_length"
#endif
#ifndef GRPC_ARG_MAX_SEND_MESSAGE_LENGTH
#define GRPC_ARG_MAX_SEND_MESSAGE_LENGTH "grpc.max_send_message_length"
#endif
#ifndef GRPC_ARG_PRIMARY_USER_AGENT_STRING
#define GRPC_ARG_PRIMARY_USER_AGENT_STRING "grpc.primary_user_agent"
#endif
// Pre-upstream-name alias kept for source compatibility with older egrpc code.
#ifndef GRPC_ARG_PRIMARY_USER_AGENT
#define GRPC_ARG_PRIMARY_USER_AGENT GRPC_ARG_PRIMARY_USER_AGENT_STRING
#endif
#ifndef GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS
#define GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS "grpc.client_idle_timeout_ms"
#endif
#ifndef GRPC_ARG_DEFAULT_AUTHORITY
#define GRPC_ARG_DEFAULT_AUTHORITY "grpc.default_authority"
#endif
#ifndef GRPC_SSL_TARGET_NAME_OVERRIDE_ARG
#define GRPC_SSL_TARGET_NAME_OVERRIDE_ARG "grpc.ssl_target_name_override"
#endif

namespace grpc {

class ChannelArguments {
 public:
  void SetInt(const std::string& key, int value) { ints_[key] = value; }
  void SetString(const std::string& key, const std::string& value) { strings_[key] = value; }

  // Upstream convenience setters for the args egrpc honors.
  void SetMaxReceiveMessageSize(int size) { SetInt(GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH, size); }
  void SetMaxSendMessageSize(int size) { SetInt(GRPC_ARG_MAX_SEND_MESSAGE_LENGTH, size); }
  // Like upstream: prepends to an already-set primary user-agent.
  void SetUserAgentPrefix(const std::string& user_agent_prefix) {
    if (user_agent_prefix.empty()) return;
    const auto it = strings_.find(GRPC_ARG_PRIMARY_USER_AGENT_STRING);
    if (it != strings_.end() && !it->second.empty()) {
      it->second = user_agent_prefix + " " + it->second;
      return;
    }
    SetString(GRPC_ARG_PRIMARY_USER_AGENT_STRING, user_agent_prefix);
  }
  // TESTING ONLY upstream: verify the server certificate against `name`
  // instead of the target host (also the default :authority).
  void SetSslTargetNameOverride(const std::string& name) {
    SetString(GRPC_SSL_TARGET_NAME_OVERRIDE_ARG, name);
  }

  // --- egrpc shim internal --------------------------------------------------
  const std::map<std::string, int>& egrpc_ints() const { return ints_; }
  const std::map<std::string, std::string>& egrpc_strings() const { return strings_; }

 private:
  std::map<std::string, int> ints_;
  std::map<std::string, std::string> strings_;
};

}  // namespace grpc
