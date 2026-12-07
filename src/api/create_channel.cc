// egrpc grpcpp shim — grpc::CreateChannel / CreateCustomChannel (design
// §4.5). Maps credentials (root CAs, in-memory mTLS identity) onto TlsConfig
// and the honored ChannelArguments (keepalive §5.2, reconnect backoff §5.3,
// max message sizes, client idle timeout, primary user-agent, default
// authority, SSL target name override) onto ChannelOptions / TlsConfig;
// everything unsupported yields a lame channel with a descriptive status
// instead of failing at call time with less context.

#include <grpcpp/create_channel.h>

#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>

#include "api/create_channel_internal.h"
#include "api/target_parse.h"
#include "core/channel_impl.h"

namespace egrpc {
namespace internal {

// "host:port", "host" (⇒ 443; also after an empty ":"), optionally prefixed
// dns:///; bracketed IPv6 (the brackets must hold an address with ':'). Hosts
// with ASCII controls, whitespace, or '/' are rejected.
bool ParseChannelTarget(const std::string& target, std::string* host, uint16_t* port) {
  std::string rest = target;
  constexpr char kDnsPrefix[] = "dns:///";
  if (rest.compare(0, sizeof(kDnsPrefix) - 1, kDnsPrefix) == 0) {
    rest = rest.substr(sizeof(kDnsPrefix) - 1);
  } else if (rest.find("://") != std::string::npos || rest.compare(0, 5, "unix:") == 0) {
    return false;  // other resolver schemes are out of scope (design §2)
  }
  if (rest.empty()) return false;

  std::string port_part;
  if (rest[0] == '[') {  // bracketed IPv6: [::1]:443
    const size_t close = rest.find(']');
    if (close == std::string::npos) return false;
    *host = rest.substr(1, close - 1);
    if (host->find(':') == std::string::npos) return false;  // "[localhost]", as upstream
    if (close + 1 < rest.size()) {
      if (rest[close + 1] != ':') return false;
      port_part = rest.substr(close + 2);  // "[::1]:" → default port, as upstream
    }
  } else {
    const size_t colon = rest.rfind(':');
    if (colon == std::string::npos) {
      *host = rest;
    } else {
      if (rest.find(':') != colon) return false;  // unbracketed IPv6
      *host = rest.substr(0, colon);
      port_part = rest.substr(colon + 1);  // "localhost:" → default port, as upstream
    }
  }
  if (host->empty()) return false;
  // A host is a DNS name or an IP literal: no ASCII controls, spaces, or path.
  for (const char c : *host) {
    const auto u = static_cast<unsigned char>(c);
    if (u <= 0x20 || u == 0x7f || c == '/') return false;
  }

  if (port_part.empty()) {
    *port = 443;
    return true;
  }
  uint32_t value = 0;
  for (char c : port_part) {
    if (c < '0' || c > '9') return false;
    value = value * 10 + static_cast<uint32_t>(c - '0');
    if (value > 65535) return false;
  }
  if (value == 0) return false;
  *port = static_cast<uint16_t>(value);
  return true;
}

bool HasAsciiControlChar(const std::string& s) {
  for (const char c : s) {
    const auto u = static_cast<unsigned char>(c);
    if (u < 0x20 || u == 0x7f) return true;
  }
  return false;
}

void ApplyAuthorityAndSslOverride(const std::string& default_authority,
                                  const std::string& ssl_target_name_override, TlsConfig* tls,
                                  ChannelOptions* options) {
  const std::string override_host = AuthorityHost(ssl_target_name_override);
  const bool has_override = !override_host.empty();
  if (has_override) {
    // SNI / certificate verification take a bare host name: drop any ":port"
    // and IPv6 brackets.
    tls->server_name_override = override_host;
    // Upstream's security connector target name: the default authority's host,
    // which (without default_authority) is the override itself.
    options->ssl_override_target_name =
        AuthorityHost(!default_authority.empty() ? default_authority : ssl_target_name_override);
  } else if (!default_authority.empty()) {
    // Upstream builds the security connector from the default authority, so it
    // is also the SNI / certificate name unless an override is given.
    tls->server_name_override = AuthorityHost(default_authority);
  }
  // Upstream: the SSL target name override also becomes the default :authority
  // unless default_authority is set explicitly.
  if (!default_authority.empty()) {
    options->default_authority = default_authority;
  } else if (has_override) {
    options->default_authority = ssl_target_name_override;
  }
}

grpc::Status BuildShimChannelSetup(const std::string& target,
                                   const std::shared_ptr<grpc::ChannelCredentials>& creds,
                                   const grpc::ChannelArguments& args, ShimChannelSetup* out) {
  using grpc::Status;
  using grpc::StatusCode;
  if (!creds) return Status(StatusCode::INVALID_ARGUMENT, "null channel credentials");
  if (!creds->egrpc_secure()) {
    return Status(StatusCode::UNIMPLEMENTED,
                  "insecure channels are not supported (egrpc v0.1 is TLS-only)");
  }
  const grpc::SslCredentialsOptions& ssl = creds->egrpc_ssl_options();
  if (ssl.pem_private_key.empty() != ssl.pem_cert_chain.empty()) {
    return Status(StatusCode::INVALID_ARGUMENT,
                  "SslCredentialsOptions pem_private_key and pem_cert_chain must be set together");
  }

  if (!ParseChannelTarget(target, &out->host, &out->port)) {
    return Status(StatusCode::INVALID_ARGUMENT, "unsupported channel target: " + target);
  }

  TlsConfig& tls = out->tls;
  tls.ca_bundle_pem = ssl.pem_root_certs;  // empty ⇒ system trust store
  tls.client_cert_chain_pem = ssl.pem_cert_chain;
  tls.client_key_pem = ssl.pem_private_key;
  out->call_creds = creds->egrpc_call_credentials();

  // Honored args (design §4.5): keepalive (§5.2), reconnect backoff (§5.3),
  // max message sizes, client idle timeout, primary user-agent, default
  // authority, SSL target name override. Everything else (including server-only
  // GRPC_ARG_MAX_CONCURRENT_STREAMS) is accepted and ignored, as upstream.
  ChannelOptions& options = out->options;
  const auto& ints = args.egrpc_ints();
  auto int_arg = [&ints](const char* key) -> const int* {
    auto it = ints.find(key);
    return it == ints.end() ? nullptr : &it->second;
  };
  if (const int* v = int_arg(GRPC_ARG_KEEPALIVE_TIME_MS); v && *v > 0) {
    options.http2.keepalive_time = std::chrono::milliseconds(*v);
  }
  if (const int* v = int_arg(GRPC_ARG_KEEPALIVE_TIMEOUT_MS); v && *v > 0) {
    options.http2.keepalive_timeout = std::chrono::milliseconds(*v);
  }
  if (const int* v = int_arg(GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS)) {
    options.http2.keepalive_permit_without_calls = (*v != 0);
  }
  // Reconnect backoff (§5.3). MIN_RECONNECT_BACKOFF is upstream's
  // MIN_CONNECT_TIMEOUT, unified with connect_timeout in egrpc.
  if (const int* v = int_arg(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS); v && *v > 0) {
    options.initial_reconnect_backoff = std::chrono::milliseconds(*v);
  }
  if (const int* v = int_arg(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS); v && *v > 0) {
    options.connect_timeout = std::chrono::milliseconds(*v);
  }
  if (const int* v = int_arg(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS); v && *v > 0) {
    options.max_reconnect_backoff = std::chrono::milliseconds(*v);
  }
  // 0 is a real zero limit (only empty messages pass). Upstream's -1 means
  // "unlimited": for sends that is egrpc's default; for receives egrpc keeps
  // its bounded default instead — the receive scanner needs a bound (design
  // §4.3).
  if (const int* v = int_arg(GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH); v && *v >= 0) {
    options.max_receive_message_size = static_cast<size_t>(*v);
  }
  if (const int* v = int_arg(GRPC_ARG_MAX_SEND_MESSAGE_LENGTH); v && *v >= 0) {
    options.max_send_message_size = static_cast<size_t>(*v);
  }
  // Upstream: INT_MAX means "infinite"; egrpc also treats <= 0 as disabled.
  if (const int* v = int_arg(GRPC_ARG_CLIENT_IDLE_TIMEOUT_MS)) {
    options.client_idle_timeout = (*v <= 0 || *v == std::numeric_limits<int>::max())
                                      ? std::chrono::milliseconds(0)
                                      : std::chrono::milliseconds(*v);
  }

  const auto& strings = args.egrpc_strings();
  auto string_arg = [&strings](const char* key) -> const std::string* {
    auto it = strings.find(key);
    return it == strings.end() ? nullptr : &it->second;
  };
  if (const std::string* v = string_arg(GRPC_ARG_PRIMARY_USER_AGENT_STRING)) {
    if (HasAsciiControlChar(*v)) {
      return Status(StatusCode::INVALID_ARGUMENT,
                    "invalid channel argument " GRPC_ARG_PRIMARY_USER_AGENT_STRING
                    ": user-agent prefix must not contain ASCII control characters");
    }
    options.user_agent_prefix = *v;
  }
  const std::string* authority = string_arg(GRPC_ARG_DEFAULT_AUTHORITY);
  const std::string* name_override = string_arg(GRPC_SSL_TARGET_NAME_OVERRIDE_ARG);
  // An empty override is treated as unset (the target / default-authority
  // host stays the TLS name).
  if (name_override != nullptr && name_override->empty()) name_override = nullptr;
  if (authority != nullptr && HasAsciiControlChar(*authority)) {
    return Status(StatusCode::INVALID_ARGUMENT,
                  "invalid channel argument " GRPC_ARG_DEFAULT_AUTHORITY
                  ": authority must not contain ASCII control characters");
  }
  if (name_override != nullptr && HasAsciiControlChar(*name_override)) {
    return Status(StatusCode::INVALID_ARGUMENT,
                  "invalid channel argument " GRPC_SSL_TARGET_NAME_OVERRIDE_ARG
                  ": name must not contain ASCII control characters");
  }
  // A malformed bracketed override ("[localhost]", "[::1") is an error; one
  // that is only a port (":443") names no host and is treated as unset.
  if (name_override != nullptr && AuthorityHost(*name_override).empty()) {
    if ((*name_override)[0] == '[') {
      return Status(StatusCode::INVALID_ARGUMENT,
                    "invalid channel argument " GRPC_SSL_TARGET_NAME_OVERRIDE_ARG
                    ": malformed bracketed host");
    }
    name_override = nullptr;
  }
  ApplyAuthorityAndSslOverride(authority != nullptr ? *authority : std::string(),
                               name_override != nullptr ? *name_override : std::string(), &tls,
                               &options);
  return Status();
}

}  // namespace internal
}  // namespace egrpc

namespace grpc {

std::shared_ptr<Channel> CreateCustomChannel(const std::string& target,
                                             const std::shared_ptr<ChannelCredentials>& creds,
                                             const ChannelArguments& args) {
  egrpc::internal::ShimChannelSetup setup;
  Status status = egrpc::internal::BuildShimChannelSetup(target, creds, args, &setup);
  if (!status.ok()) return Channel::Lame(std::move(status));
  return Channel::FromImpl(
      std::make_unique<egrpc::internal::ChannelImpl>(setup.host, setup.port, std::move(setup.tls),
                                                     std::move(setup.options)),
      std::move(setup.call_creds));
}

std::shared_ptr<Channel> CreateChannel(const std::string& target,
                                       const std::shared_ptr<ChannelCredentials>& creds) {
  return CreateCustomChannel(target, creds, ChannelArguments());
}

}  // namespace grpc
