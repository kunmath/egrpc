// egrpc grpcpp shim — channel and call credentials (design §4.5).
//
// v0.1 is TLS-only: SslCredentials maps onto TlsConfig in CreateChannel;
// InsecureChannelCredentials is compile-present but yields a lame channel whose
// calls fail with UNIMPLEMENTED.
//
// CallCredentials (AccessTokenCredentials, MetadataCredentialsFromPlugin,
// CompositeCallCredentials, CompositeChannelCredentials, and
// ClientContext::set_credentials) run on the caller thread before the RPC is
// enqueued onto the EventThread, preserving the §3 threading-ownership
// invariants.
#pragma once

#include <grpcpp/security/auth_context.h>
#include <grpcpp/support/config.h>
#include <grpcpp/support/status.h>
#include <grpcpp/support/string_ref.h>

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <utility>

namespace grpc {

class CallCredentials {
 public:
  virtual ~CallCredentials() = default;

  virtual grpc::string DebugString() { return "CallCredentials"; }

  // --- egrpc shim internal --------------------------------------------------
  // Appends auth metadata for one call on the caller thread. Returns OK or an
  // error status (matching upstream plugin failure semantics: UNAVAILABLE).
  // When `check_abort` is non-empty, composite credentials invoke it before
  // and after each child credential so cancellation or deadline expiry skips
  // subsequent plugins and is never masked by a slow plugin failure.
  virtual Status egrpc_apply_metadata(string_ref service_url, string_ref method_name,
                                      const AuthContext& auth_context,
                                      std::multimap<std::string, std::string>* metadata,
                                      const std::function<Status()>& check_abort = {}) const = 0;
};

// User-defined per-call metadata credentials plugin, matching upstream
// grpc::MetadataCredentialsPlugin.
//
// Scope & threading contract in egrpc v0.1:
//   - GetMetadata() runs synchronously on the caller thread *before* the call
//     is submitted to the EventThread (and therefore before TLS handshake and
//     before the per-call :authority check).
//   - `channel_auth_context` is a synthetic context reporting
//     transport_security_type="ssl" with IsPeerAuthenticated() == false and no
//     peer certificate identity; plugins that inspect the verified peer or
//     require post-handshake invocation are outside v0.1 scope.
//   - Because GetMetadata() runs synchronously on the caller thread, egrpc
//     cannot interrupt a hung plugin on TryCancel() or deadline expiry; keep
//     plugins bounded or non-blocking.
//   - GetMetadata() may be called concurrently from multiple caller threads
//     sharing one channel and must be thread-safe.
class MetadataCredentialsPlugin {
 public:
  virtual ~MetadataCredentialsPlugin() = default;

  // Kept for signature parity; egrpc always invokes GetMetadata() on the
  // caller thread before enqueuing the RPC onto the EventThread.
  virtual bool IsBlocking() const { return true; }

  virtual const char* GetType() const { return ""; }

  // Gets the auth metadata produced by this plugin.
  // service_url is "https://<authority>/<package.Service>" (with default port
  // :443 stripped) and method_name is "<Method>".
  virtual grpc::Status GetMetadata(grpc::string_ref service_url, grpc::string_ref method_name,
                                   const grpc::AuthContext& channel_auth_context,
                                   std::multimap<grpc::string, grpc::string>* metadata) = 0;

  virtual grpc::string DebugString() {
    return "MetadataCredentialsPlugin did not provide a debug string";
  }
};

struct SslCredentialsOptions {
  // PEM root CA bundle the server certificate is verified against. Empty ⇒
  // the system default trust store.
  grpc::string pem_root_certs;
  // Optional mTLS client identity (both or neither): PEM private key and the
  // PEM certificate chain (leaf first, then intermediates).
  grpc::string pem_private_key;
  grpc::string pem_cert_chain;
};

// Opaque credential handle consumed by CreateChannel. Not user-derivable;
// only the factories below create it.
class ChannelCredentials {
 public:
  // --- egrpc shim internal --------------------------------------------------
  bool egrpc_secure() const { return secure_; }
  const SslCredentialsOptions& egrpc_ssl_options() const { return ssl_options_; }
  const std::shared_ptr<CallCredentials>& egrpc_call_credentials() const { return call_creds_; }

 private:
  friend std::shared_ptr<ChannelCredentials> SslCredentials(const SslCredentialsOptions&);
  friend std::shared_ptr<ChannelCredentials> InsecureChannelCredentials();
  friend std::shared_ptr<ChannelCredentials> CompositeChannelCredentials(
      const std::shared_ptr<ChannelCredentials>&, const std::shared_ptr<CallCredentials>&);

  ChannelCredentials(bool secure, SslCredentialsOptions ssl_options,
                     std::shared_ptr<CallCredentials> call_creds = nullptr)
      : secure_(secure), ssl_options_(std::move(ssl_options)), call_creds_(std::move(call_creds)) {}

  const bool secure_;
  const SslCredentialsOptions ssl_options_;
  const std::shared_ptr<CallCredentials> call_creds_;
};

inline std::shared_ptr<ChannelCredentials> SslCredentials(const SslCredentialsOptions& options) {
  return std::shared_ptr<ChannelCredentials>(new ChannelCredentials(true, options));
}

inline std::shared_ptr<ChannelCredentials> InsecureChannelCredentials() {
  return std::shared_ptr<ChannelCredentials>(new ChannelCredentials(false, {}));
}

// Builds OAuth2/bearer access-token call credentials sending
// "authorization: Bearer <access_token>".
std::shared_ptr<CallCredentials> AccessTokenCredentials(const grpc::string& access_token);

// Wraps a user MetadataCredentialsPlugin as CallCredentials. Returns nullptr
// if `plugin` is null.
std::shared_ptr<CallCredentials> MetadataCredentialsFromPlugin(
    std::unique_ptr<MetadataCredentialsPlugin> plugin);

// Combines two CallCredentials; returns nullptr if either argument is null.
std::shared_ptr<CallCredentials> CompositeCallCredentials(
    const std::shared_ptr<CallCredentials>& creds1, const std::shared_ptr<CallCredentials>& creds2);

// Combines secure ChannelCredentials with CallCredentials; returns nullptr if
// either argument is null or if `channel_creds` is insecure (call credentials
// are never sent over plaintext).
std::shared_ptr<ChannelCredentials> CompositeChannelCredentials(
    const std::shared_ptr<ChannelCredentials>& channel_creds,
    const std::shared_ptr<CallCredentials>& call_creds);

}  // namespace grpc
