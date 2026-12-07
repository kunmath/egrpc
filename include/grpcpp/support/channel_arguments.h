// egrpc grpcpp shim — grpc::ChannelArguments (design §4.5): accept-and-
// ignore unknown args; CreateCustomChannel honors the keepalive args
// (§5.2), the reconnect backoff args (§5.3), the max message sizes, the
// primary user-agent prefix, the client idle timeout, the default authority,
// and the SSL target name override. The GRPC_ARG_* names come from
// <grpc/impl/channel_arg_names.h>, a copy of upstream's key list.
#pragma once

#include <grpc/impl/channel_arg_names.h>
#include <grpc/impl/compression_types.h>
#include <grpcpp/resource_quota.h>

#include <map>
#include <string>

// Pre-upstream-name alias kept for source compatibility with older egrpc code
// (not an upstream macro).
#ifndef GRPC_ARG_PRIMARY_USER_AGENT
#define GRPC_ARG_PRIMARY_USER_AGENT GRPC_ARG_PRIMARY_USER_AGENT_STRING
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

  // Upstream setters egrpc stores and ignores: there are no LB policies or
  // service configs (always pick_first) and no compression (design §2) — a
  // non-NONE algorithm is accepted and requests still go out uncompressed.
  void SetLoadBalancingPolicyName(const std::string& lb_policy_name) {
    SetString(GRPC_ARG_LB_POLICY_NAME, lb_policy_name);
  }
  void SetServiceConfigJSON(const std::string& service_config_json) {
    SetString(GRPC_ARG_SERVICE_CONFIG, service_config_json);
  }
  void SetCompressionAlgorithm(grpc_compression_algorithm algorithm) {
    SetInt(GRPC_COMPRESSION_CHANNEL_DEFAULT_ALGORITHM, static_cast<int>(algorithm));
  }
  void SetResourceQuota(const ResourceQuota& /*resource_quota*/) {}

  // --- egrpc shim internal --------------------------------------------------
  const std::map<std::string, int>& egrpc_ints() const { return ints_; }
  const std::map<std::string, std::string>& egrpc_strings() const { return strings_; }

 private:
  std::map<std::string, int> ints_;
  std::map<std::string, std::string> strings_;
};

}  // namespace grpc
