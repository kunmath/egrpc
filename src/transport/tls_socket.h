// egrpc — TLS client socket: non-blocking connect + OpenSSL handshake,
// ALPN h2-only, certificate verification on by default (design §4.1).
//
// Owned exclusively by the EventThread after StartConnect(); all methods are
// single-threaded by contract (design §3). The socket never blocks: the owner
// polls fd() for DesiredPollEvents() and calls ContinueConnect() until the
// state leaves the connecting phases, then uses Read()/Write(). Connect
// timeout is the owner's job (a TimerHeap entry that calls Close()).
#pragma once

#include <netinet/in.h>
#include <sys/socket.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "transport/dns_resolver.h"

// Forward-declare OpenSSL types so this header does not leak <openssl/*.h>.
typedef struct ssl_ctx_st SSL_CTX;
typedef struct ssl_st SSL;
typedef struct ssl_session_st SSL_SESSION;

namespace egrpc {
namespace internal {

struct TlsConfig {
  // Root CA bundle: file path, or inline PEM (wins over the path when both
  // are set). When neither is set, the system default trust store is used.
  std::string ca_bundle_path;
  std::string ca_bundle_pem;

  // Optional mTLS client identity (PEM file paths; both or neither).
  std::string client_cert_path;
  std::string client_key_path;

  // Optional in-memory mTLS client identity (both or neither): the leaf
  // certificate followed by any intermediates, and its unencrypted private
  // key. Mutually exclusive with the path variant above.
  std::string client_cert_chain_pem;
  std::string client_key_pem;

  // When non-empty, used instead of the connect host for SNI and certificate
  // hostname/IP verification (GRPC_SSL_TARGET_NAME_OVERRIDE_ARG).
  std::string server_name_override;

  // TEST RIGS ONLY: skips certificate chain and hostname verification.
  // Never set this in production code paths.
  bool insecure_skip_verify_for_testing_only = false;
};

// EventThread-owned reusable OpenSSL client context + single-slot TLS session
// cache (TLS 1.3 NewSessionTicket / TLS 1.2 session resumption). Reusing this
// across channel reconnects avoids re-parsing CA bundles and client certs on
// every reconnect and enables 1-RTT session resumption.
class TlsClientContext {
 public:
  TlsClientContext() = default;
  ~TlsClientContext();

  TlsClientContext(const TlsClientContext&) = delete;
  TlsClientContext& operator=(const TlsClientContext&) = delete;

  // Initializes SSL_CTX from `config` (idempotent if already ok()). Returns
  // false and populates `*error` on failure without leaving a partial context.
  bool Init(const TlsConfig& config, std::string* error);
  bool ok() const { return ssl_ctx_ != nullptr; }
  bool verify_peer() const { return verify_peer_; }
  SSL_CTX* ssl_ctx() const { return ssl_ctx_; }

  // Takes ownership of one ref to `sess`, replacing any prior cached session.
  void StoreSession(SSL_SESSION* sess);
  // Transfers ownership of one ref to the cached session (clearing the slot),
  // or returns nullptr if none is cached.
  SSL_SESSION* TakeSession();
  bool has_cached_session() const { return cached_session_ != nullptr; }
  void ClearSession();

 private:
  bool LoadClientIdentityPem(const TlsConfig& config, std::string* error);

  SSL_CTX* ssl_ctx_ = nullptr;
  SSL_SESSION* cached_session_ = nullptr;
  bool verify_peer_ = true;
};

// Cached decoded SANs and subject CN extracted once from the verified peer
// certificate at handshake completion (avoids per-call X509 ASN.1 decoding).
struct PeerCertNames {
  bool valid = false;
  bool has_cn = false;
  std::string cn;
  std::vector<std::string> sans;
};

class TlsSocket {
 public:
  enum class State {
    kIdle,           // constructed, StartConnect not yet called
    kTcpConnecting,  // non-blocking connect() in flight
    kTlsHandshake,   // TCP up, SSL_connect in progress
    kConnected,      // handshake done, ALPN h2 verified
    kFailed,         // terminal; error() has detail
    kClosed,         // Close() called
  };

  enum class IoStatus {
    kOk,
    kWantRead,   // re-arm poll for POLLIN and retry
    kWantWrite,  // re-arm poll for POLLOUT and retry
    kEof,        // clean TLS shutdown by peer
    kError,      // terminal; error() has detail
  };

  TlsSocket() = default;
  ~TlsSocket();

  TlsSocket(const TlsSocket&) = delete;
  TlsSocket& operator=(const TlsSocket&) = delete;

  // Starts a non-blocking connect to the first of `addresses` (pre-resolved
  // by DnsResolver on its helper thread, design §4.1); remaining addresses
  // are fallbacks tried on TCP connect failure and on TLS handshake / ALPN
  // failure (fd() may then change; owners must re-watch it). When every
  // address fails, the most informative TLS/ALPN error seen is reported. `host` is used for SNI and
  // certificate hostname verification unless config.server_name_override is
  // set. Returns false and sets state kFailed
  // on immediate failure (empty address list, socket creation, or CA/cert
  // config errors). This is the overload M6's ChannelImpl uses.
  // If `reusable_ctx` is non-null, it must outlive this TlsSocket; its SSL_CTX
  // is initialized lazily once and reused across reconnects along with any
  // TLS session ticket.
  bool StartConnect(const std::string& host, const std::vector<ResolvedAddress>& addresses,
                    const TlsConfig& config, TlsClientContext* reusable_ctx = nullptr);

  // Blocking convenience wrapper for standalone probes and tests (the M1/M2
  // tls_connect / h2_keepalive probes): resolves host:port with a blocking
  // getaddrinfo (ResolveBlocking) on the calling thread, then delegates to
  // the pre-resolved overload. Never use it on a reconnecting channel's
  // EventThread.
  bool StartConnect(const std::string& host, uint16_t port, const TlsConfig& config);

  // Drives TCP connect + TLS handshake. Call after StartConnect() and then
  // whenever poll() reports readiness on fd(), until state() is kConnected
  // or kFailed. kOk means kConnected.
  IoStatus ContinueConnect();

  // POLLIN/POLLOUT the owner should poll for in the current state.
  short DesiredPollEvents() const;

  // Valid only in kConnected. kOk sets *n > 0.
  IoStatus Read(void* buf, size_t len, size_t* n);
  IoStatus Write(const void* buf, size_t len, size_t* n);

  // Best-effort close: one non-blocking SSL_shutdown attempt (graceful only),
  // then close(2). Idempotent. (Design §5.7: bounded, never hangs.) Pass
  // graceful=false when an SSL_read_ex/SSL_write_ex returned WANT_READ/
  // WANT_WRITE and was never retried: OpenSSL forbids issuing another
  // operation (including SSL_shutdown) on it, so the close is abortive.
  void Close(bool graceful = true);

  // Abandons the current address attempt (e.g. on a per-address connect
  // timeout): records `reason` as the attempt's failure, tears down only
  // this attempt's SSL* and fd (the SSL_CTX and remaining addresses
  // survive), and moves to the next address, exactly like a TLS handshake
  // failure. fd() changes; owners must re-watch it. Returns kWantWrite /
  // kWantRead / kOk for the next attempt's progress, or kError (state
  // kFailed) when no address remains. Valid only in kTcpConnecting or
  // kTlsHandshake; otherwise returns kError without changing state.
  IoStatus SkipToNextAddress(const std::string& reason);

  // Usable addresses accepted by StartConnect (0 before it and after
  // Fail/Close).
  size_t address_count() const { return addresses_.size(); }
  // Addresses not yet tried, excluding the one currently being attempted.
  // Whether the verified peer certificate also covers `host` (DNS name or IP
  // literal), for per-call :authority overrides (upstream check_call_host).
  // Always true when verification is disabled.
  bool PeerMatchesHost(const std::string& host) const;
  // The name used for SNI and certificate verification.
  const std::string& tls_name() const { return tls_name_; }
  size_t remaining_addresses() const { return addresses_.size() - next_address_; }

  int fd() const { return fd_; }
  State state() const { return state_; }
  // Human-readable failure detail (valid in kFailed).
  const std::string& error() const { return error_; }
  // Negotiated ALPN protocol (valid in kConnected; always "h2").
  const std::string& alpn() const { return alpn_; }
  // True if the completed TLS handshake resumed a cached session.
  bool session_reused() const { return session_reused_; }

  // Internal OpenSSL session-ticket trampoline hook (EventThread only).
  int OnSessionTicket(SSL_SESSION* sess);

 private:
  // Opens a non-blocking socket to addresses_[next_address_] and starts
  // connect(); advances next_address_. Returns false when out of addresses.
  bool TryNextAddress();
  IoStatus CheckTcpConnected();  // SO_ERROR check after POLLOUT
  IoStatus ContinueTlsHandshake();
  // Handshake/ALPN failure on the current address: records `detail`, tears
  // down only this attempt's SSL* and fd, and moves to the next address
  // (Fail(detail) when none remain).
  IoStatus HandleTlsFailure(const std::string& detail);
  IoStatus Fail(const std::string& message);  // → kFailed, closes fd
  // Maps an SSL_get_error result to an IoStatus; fills error_ on kError.
  IoStatus MapSslError(int ssl_error, int syscall_errno, const char* op);

  State state_ = State::kIdle;
  int fd_ = -1;
  std::unique_ptr<TlsClientContext> owned_ctx_;  // set only when no reusable_ctx passed
  TlsClientContext* ctx_ = nullptr;              // non-owning view of active context
  SSL* ssl_ = nullptr;
  SSL_SESSION* pending_session_ = nullptr;  // promoted to ctx_ only after kConnected
  bool session_reused_ = false;
  PeerCertNames peer_names_;
  std::string host_;      // connect host (error messages)
  std::string tls_name_;  // SNI + hostname verification (host_ or override)
  bool verify_peer_ = true;
  std::string error_;
  // Last TLS handshake/ALPN failure across fallback addresses; preferred
  // over a later address's TCP error when all addresses are exhausted.
  std::string last_tls_error_;
  std::string alpn_;
  short desired_events_ = 0;

  std::vector<sockaddr_storage> addresses_;
  std::vector<socklen_t> address_lens_;
  size_t next_address_ = 0;
};

// Host part of an :authority value ("host", "host:port", "[v6]:port").
std::string AuthorityHost(const std::string& authority);

// A fully qualified name's terminal root dot ("localhost.") names the same
// host; certificates never carry it, so SNI and matching drop it. A dotted IP
// literal ("127.0.0.1.") keeps it and is treated as a DNS name, as upstream.
std::string WithoutRootDot(std::string name);

}  // namespace internal
}  // namespace egrpc
