// egrpc — TLS client socket (design §4.1).

#include "transport/tls_socket.h"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <unistd.h>

#include <cerrno>
#include <climits>
#include <cstring>

namespace egrpc {
namespace internal {

namespace {

// ALPN protocol list in wire format: length-prefixed "h2", nothing else
// (design §4.1: no h2c fallback, no http/1.1 tolerance).
const unsigned char kAlpnH2[] = {2, 'h', '2'};

std::string SslErrorQueueString() {
  std::string out;
  unsigned long code;  // NOLINT(runtime/int) — OpenSSL API type
  while ((code = ERR_get_error()) != 0) {
    char buf[256];
    ERR_error_string_n(code, buf, sizeof(buf));
    if (!out.empty()) out += "; ";
    out += buf;
  }
  return out.empty() ? "unknown OpenSSL error" : out;
}

bool IsIpLiteral(const std::string& host) {
  in_addr v4;
  in6_addr v6;
  return inet_pton(AF_INET, host.c_str(), &v4) == 1 || inet_pton(AF_INET6, host.c_str(), &v6) == 1;
}

// TLS 1.2 suites: ECDHE (forward secrecy) + AEAD only. TLS 1.3 suites keep
// OpenSSL's defaults (all AEAD).
const char kTls12CipherList[] =
    "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:"
    "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:"
    "ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305";

// Passphrase callback that refuses: encrypted keys fail to load instead of
// OpenSSL's default callback prompting on the controlling terminal.
int NoPassphrase(char* /*buf*/, int /*size*/, int /*rwflag*/, void* /*userdata*/) { return 0; }

// True when the error queue's last entry is the benign end-of-input marker a
// PEM read loop hits after the final object (or the queue is empty).
// BIO_new_mem_buf takes an int length.
BIO* NewPemBio(const std::string& pem) {
  if (pem.size() > static_cast<size_t>(INT_MAX)) return nullptr;
  return BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size()));
}

bool HasSubjectAltName(X509* cert) {
  auto* names =
      static_cast<GENERAL_NAMES*>(X509_get_ext_d2i(cert, NID_subject_alt_name, nullptr, nullptr));
  if (names == nullptr) return false;
  // Upstream counts only DNS, URI, email, and IP SANs.
  bool any = false;
  for (int i = 0; i < sk_GENERAL_NAME_num(names) && !any; ++i) {
    const int type = sk_GENERAL_NAME_value(names, i)->type;
    any = type == GEN_DNS || type == GEN_URI || type == GEN_EMAIL || type == GEN_IPADD;
  }
  GENERAL_NAMES_free(names);
  return any;
}

// Upstream tsi_ssl_peer_matches_name(): the subject CN is consulted only when
// the certificate has no DNS/URI/email/IP subjectAltName (OpenSSL alone would
// also use it when SANs exist but none is a DNS name). Partial wildcards never
// match.
bool CertMatchesName(X509* cert, const std::string& raw_name) {
  const std::string name = WithoutRootDot(raw_name);
  if (IsIpLiteral(name)) return X509_check_ip_asc(cert, name.c_str(), 0) == 1;
  unsigned int flags = X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS;
  if (HasSubjectAltName(cert)) flags |= X509_CHECK_FLAG_NEVER_CHECK_SUBJECT;
  return X509_check_host(cert, name.data(), name.size(), flags, nullptr) == 1;
}

bool PemEndOfInput() {
  const unsigned long e = ERR_peek_last_error();  // NOLINT(runtime/int)
  return e == 0 || (ERR_GET_LIB(e) == ERR_LIB_PEM && ERR_GET_REASON(e) == PEM_R_NO_START_LINE);
}

}  // namespace

TlsSocket::~TlsSocket() { Close(); }

bool TlsSocket::CreateSslContext(const TlsConfig& config) {
  ssl_ctx_ = SSL_CTX_new(TLS_client_method());
  if (ssl_ctx_ == nullptr) {
    error_ = "SSL_CTX_new failed: " + SslErrorQueueString();
    return false;
  }
  if (SSL_CTX_set_min_proto_version(ssl_ctx_, TLS1_2_VERSION) != 1) {
    error_ = "failed to set TLS 1.2 minimum: " + SslErrorQueueString();
    return false;
  }
  if (SSL_CTX_set_cipher_list(ssl_ctx_, kTls12CipherList) != 1) {
    error_ = "failed to set TLS 1.2 cipher list: " + SslErrorQueueString();
    return false;
  }
  SSL_CTX_set_options(ssl_ctx_, SSL_OP_NO_RENEGOTIATION);
  SSL_CTX_set_default_passwd_cb(ssl_ctx_, NoPassphrase);
  SSL_CTX_set_mode(ssl_ctx_, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
  if (SSL_CTX_set_alpn_protos(ssl_ctx_, kAlpnH2, sizeof(kAlpnH2)) != 0) {
    error_ = "failed to set ALPN protocols: " + SslErrorQueueString();
    return false;
  }

  verify_peer_ = !config.insecure_skip_verify_for_testing_only;
  if (verify_peer_) {
    SSL_CTX_set_verify(ssl_ctx_, SSL_VERIFY_PEER, nullptr);
    if (!config.ca_bundle_pem.empty()) {
      BIO* bio = NewPemBio(config.ca_bundle_pem);
      if (bio == nullptr) {
        error_ = "failed to allocate BIO for CA bundle";
        return false;
      }
      X509_STORE* store = SSL_CTX_get_cert_store(ssl_ctx_);
      int added = 0;
      ERR_clear_error();
      for (;;) {
        X509* cert = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
        if (cert == nullptr) break;
        const int ok = X509_STORE_add_cert(store, cert);
        X509_free(cert);
        if (ok == 1) ++added;
      }
      // PEM_R_NO_START_LINE is the expected end of the bundle; anything else
      // is a malformed certificate, which upstream rejects too.
      const bool clean_end = PemEndOfInput();
      if (!clean_end) error_ = "malformed certificate in CA bundle PEM: " + SslErrorQueueString();
      ERR_clear_error();
      BIO_free(bio);
      if (!clean_end) return false;
      if (added == 0) {
        error_ = "CA bundle PEM contained no certificates";
        return false;
      }
    } else if (!config.ca_bundle_path.empty()) {
      if (SSL_CTX_load_verify_locations(ssl_ctx_, config.ca_bundle_path.c_str(), nullptr) != 1) {
        error_ =
            "failed to load CA bundle '" + config.ca_bundle_path + "': " + SslErrorQueueString();
        return false;
      }
    } else if (SSL_CTX_set_default_verify_paths(ssl_ctx_) != 1) {
      error_ = "failed to load system default CA paths: " + SslErrorQueueString();
      return false;
    }
  } else {
    SSL_CTX_set_verify(ssl_ctx_, SSL_VERIFY_NONE, nullptr);
  }

  const bool have_paths = !config.client_cert_path.empty() || !config.client_key_path.empty();
  const bool have_pem = !config.client_cert_chain_pem.empty() || !config.client_key_pem.empty();
  if (have_paths && have_pem) {
    error_ =
        "mTLS client identity must be given either as file paths or as in-memory PEM, not both";
    return false;
  }
  if (have_pem) return LoadClientIdentityPem(config);
  if (have_paths) {
    if (config.client_cert_path.empty() || config.client_key_path.empty()) {
      error_ = "mTLS config requires both client_cert_path and client_key_path";
      return false;
    }
    if (SSL_CTX_use_certificate_chain_file(ssl_ctx_, config.client_cert_path.c_str()) != 1) {
      error_ = "failed to load client certificate '" + config.client_cert_path +
               "': " + SslErrorQueueString();
      return false;
    }
    if (SSL_CTX_use_PrivateKey_file(ssl_ctx_, config.client_key_path.c_str(), SSL_FILETYPE_PEM) !=
        1) {
      error_ =
          "failed to load client key '" + config.client_key_path + "': " + SslErrorQueueString();
      return false;
    }
    if (SSL_CTX_check_private_key(ssl_ctx_) != 1) {
      error_ = "client certificate and key do not match: " + SslErrorQueueString();
      return false;
    }
  }
  return true;
}

bool TlsSocket::LoadClientIdentityPem(const TlsConfig& config) {
  if (config.client_cert_chain_pem.empty() || config.client_key_pem.empty()) {
    error_ = "mTLS config requires both client_cert_chain_pem and client_key_pem";
    return false;
  }

  BIO* bio = NewPemBio(config.client_cert_chain_pem);
  if (bio == nullptr) {
    error_ = "failed to allocate BIO for client certificate chain";
    return false;
  }
  ERR_clear_error();
  X509* leaf = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
  if (leaf == nullptr) {
    BIO_free(bio);
    error_ = "client certificate chain PEM contained no certificate: " + SslErrorQueueString();
    return false;
  }
  const int leaf_ok = SSL_CTX_use_certificate(ssl_ctx_, leaf);
  X509_free(leaf);
  if (leaf_ok != 1) {
    BIO_free(bio);
    error_ = "failed to use client certificate: " + SslErrorQueueString();
    return false;
  }
  for (;;) {
    X509* cert = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
    if (cert == nullptr) break;
    const int ok = SSL_CTX_add1_chain_cert(ssl_ctx_, cert);
    X509_free(cert);
    if (ok != 1) {
      BIO_free(bio);
      error_ = "failed to add client chain certificate: " + SslErrorQueueString();
      return false;
    }
  }
  BIO_free(bio);
  if (!PemEndOfInput()) {
    error_ = "malformed certificate in client certificate chain PEM: " + SslErrorQueueString();
    return false;
  }
  ERR_clear_error();  // expected PEM_R_NO_START_LINE after the last certificate

  bio = NewPemBio(config.client_key_pem);
  if (bio == nullptr) {
    error_ = "failed to allocate BIO for client key";
    return false;
  }
  EVP_PKEY* key = PEM_read_bio_PrivateKey(bio, nullptr, NoPassphrase, nullptr);
  BIO_free(bio);
  if (key == nullptr) {
    error_ = "failed to parse client key PEM: " + SslErrorQueueString();
    return false;
  }
  const int key_ok = SSL_CTX_use_PrivateKey(ssl_ctx_, key);
  EVP_PKEY_free(key);
  if (key_ok != 1) {
    error_ = "failed to use client key: " + SslErrorQueueString();
    return false;
  }
  if (SSL_CTX_check_private_key(ssl_ctx_) != 1) {
    error_ = "client certificate and key do not match: " + SslErrorQueueString();
    return false;
  }
  return true;
}

namespace {

uint16_t PortOf(const ResolvedAddress& ra) {
  if (ra.addr.ss_family == AF_INET && ra.len >= sizeof(sockaddr_in)) {
    return ntohs(reinterpret_cast<const sockaddr_in*>(&ra.addr)->sin_port);
  }
  if (ra.addr.ss_family == AF_INET6 && ra.len >= sizeof(sockaddr_in6)) {
    return ntohs(reinterpret_cast<const sockaddr_in6*>(&ra.addr)->sin6_port);
  }
  return 0;
}

}  // namespace

bool TlsSocket::StartConnect(const std::string& host, uint16_t port, const TlsConfig& config) {
  if (state_ != State::kIdle) {
    Fail("StartConnect called twice on the same TlsSocket");
    return false;
  }
  ResolveResult res = ResolveBlocking(host, port);
  if (!res.ok()) {
    Fail(res.error.empty() ? "resolution of '" + host + "' returned no usable addresses"
                           : res.error);
    return false;
  }
  return StartConnect(host, res.addresses, config);
}

bool TlsSocket::StartConnect(const std::string& host, const std::vector<ResolvedAddress>& addresses,
                             const TlsConfig& config) {
  if (state_ != State::kIdle) {
    Fail("StartConnect called twice on the same TlsSocket");
    return false;
  }
  if (addresses.empty()) {
    Fail("no resolved addresses for '" + host + "'");
    return false;
  }
  host_ = host;
  tls_name_ =
      WithoutRootDot(config.server_name_override.empty() ? host : config.server_name_override);
  last_tls_error_.clear();

  if (!CreateSslContext(config)) {
    Fail(error_);
    return false;
  }

  for (const ResolvedAddress& ra : addresses) {
    if (ra.len == 0 || ra.len > sizeof(sockaddr_storage)) continue;
    addresses_.push_back(ra.addr);
    address_lens_.push_back(ra.len);
  }
  if (addresses_.empty()) {
    Fail("no usable resolved addresses for '" + host + "'");
    return false;
  }

  if (!TryNextAddress()) {
    Fail("could not connect to '" + host + ":" + std::to_string(PortOf(addresses.front())) +
         "': " + error_);
    return false;
  }
  return true;
}

bool TlsSocket::TryNextAddress() {
  while (next_address_ < addresses_.size()) {
    const size_t i = next_address_++;
    const auto* addr = reinterpret_cast<const sockaddr*>(&addresses_[i]);
    fd_ = socket(addr->sa_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_TCP);
    if (fd_ < 0) {
      error_ = std::string("socket() failed: ") + std::strerror(errno);
      continue;
    }
    const int one = 1;
    setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (connect(fd_, addr, address_lens_[i]) == 0) {
      state_ = State::kTlsHandshake;
      desired_events_ = POLLOUT;
      error_.clear();  // drop failure text from earlier fallback addresses
      return true;
    }
    if (errno == EINPROGRESS) {
      state_ = State::kTcpConnecting;
      desired_events_ = POLLOUT;
      error_.clear();
      return true;
    }
    error_ = std::string("connect() failed: ") + std::strerror(errno);
    close(fd_);
    fd_ = -1;
  }
  if (error_.empty()) error_ = "no addresses to try";
  return false;
}

TlsSocket::IoStatus TlsSocket::CheckTcpConnected() {
  int so_error = 0;
  socklen_t len = sizeof(so_error);
  if (getsockopt(fd_, SOL_SOCKET, SO_ERROR, &so_error, &len) != 0) so_error = errno;
  if (so_error != 0) {
    error_ = std::string("connect() failed: ") + std::strerror(so_error);
    close(fd_);
    fd_ = -1;
    if (TryNextAddress()) {
      // Moved on to the next resolved address; still connecting.
      return state_ == State::kTlsHandshake ? ContinueTlsHandshake() : IoStatus::kWantWrite;
    }
    // An earlier address got as far as TLS: its handshake/ALPN error is more
    // informative than this fallback address's connect() error.
    if (!last_tls_error_.empty()) return Fail(last_tls_error_);
    return Fail("could not connect to '" + host_ + "': " + error_);
  }
  state_ = State::kTlsHandshake;
  return ContinueTlsHandshake();
}

TlsSocket::IoStatus TlsSocket::ContinueTlsHandshake() {
  if (ssl_ == nullptr) {
    ssl_ = SSL_new(ssl_ctx_);
    if (ssl_ == nullptr) return Fail("SSL_new failed: " + SslErrorQueueString());
    if (SSL_set_fd(ssl_, fd_) != 1) return Fail("SSL_set_fd failed: " + SslErrorQueueString());
    SSL_set_connect_state(ssl_);
    if (IsIpLiteral(tls_name_)) {
      // No SNI for IP literals (RFC 6066); verify against the certificate's
      // IP subjectAltName instead.
      if (verify_peer_) {
        X509_VERIFY_PARAM* param = SSL_get0_param(ssl_);
        if (X509_VERIFY_PARAM_set1_ip_asc(param, tls_name_.c_str()) != 1) {
          return Fail("failed to set IP for certificate verification: " + SslErrorQueueString());
        }
      }
    } else {
      if (SSL_set_tlsext_host_name(ssl_, tls_name_.c_str()) != 1) {
        return Fail("failed to set SNI host name: " + SslErrorQueueString());
      }
      if (verify_peer_) {
        SSL_set_hostflags(ssl_, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
        if (SSL_set1_host(ssl_, tls_name_.c_str()) != 1) {
          return Fail("failed to set verification host name: " + SslErrorQueueString());
        }
      }
    }
  }

  ERR_clear_error();
  const int rc = SSL_connect(ssl_);
  if (rc == 1) {
    if (verify_peer_ && !IsIpLiteral(tls_name_)) {
      X509* cert = SSL_get_peer_certificate(ssl_);
      const bool name_ok = cert != nullptr && CertMatchesName(cert, tls_name_);
      X509_free(cert);
      if (!name_ok) {
        return HandleTlsFailure("TLS handshake with '" + host_ +
                                "' failed: certificate verification failed: hostname mismatch");
      }
    }
    const unsigned char* proto = nullptr;
    unsigned int proto_len = 0;
    SSL_get0_alpn_selected(ssl_, &proto, &proto_len);
    if (proto_len != 2 || std::memcmp(proto, "h2", 2) != 0) {
      return HandleTlsFailure("server did not negotiate HTTP/2 via ALPN");
    }
    alpn_.assign(reinterpret_cast<const char*>(proto), proto_len);
    state_ = State::kConnected;
    desired_events_ = POLLIN;
    return IoStatus::kOk;
  }
  const int saved_errno = errno;
  const int ssl_error = SSL_get_error(ssl_, rc);
  if (ssl_error == SSL_ERROR_WANT_READ) {
    desired_events_ = POLLIN;
    return IoStatus::kWantRead;
  }
  if (ssl_error == SSL_ERROR_WANT_WRITE) {
    desired_events_ = POLLOUT;
    return IoStatus::kWantWrite;
  }
  // Terminal handshake failure — surface ALPN and certificate problems
  // specifically. A strict server rejects our h2-only offer with a fatal
  // no_application_protocol alert before the handshake completes.
  if (ERR_GET_REASON(ERR_peek_error()) == SSL_AD_REASON_OFFSET + TLS1_AD_NO_APPLICATION_PROTOCOL) {
    ERR_clear_error();
    return HandleTlsFailure("server did not negotiate HTTP/2 via ALPN");
  }
  const long verify = SSL_get_verify_result(ssl_);  // NOLINT(runtime/int)
  std::string detail = SslErrorQueueString();
  if (verify != X509_V_OK) {
    detail = std::string("certificate verification failed: ") +
             X509_verify_cert_error_string(verify) + " (" + detail + ")";
  } else if (ssl_error == SSL_ERROR_SYSCALL) {
    detail = saved_errno != 0
                 ? std::string("TLS handshake I/O error: ") + std::strerror(saved_errno)
                 : "connection closed during TLS handshake";
  }
  return HandleTlsFailure("TLS handshake with '" + host_ + "' failed: " + detail);
}

TlsSocket::IoStatus TlsSocket::HandleTlsFailure(const std::string& detail) {
  last_tls_error_ = detail;
  // Per-attempt teardown only: ssl_ctx_ and the remaining addresses survive.
  if (ssl_ != nullptr) {
    SSL_free(ssl_);
    ssl_ = nullptr;
  }
  if (fd_ >= 0) {
    close(fd_);
    fd_ = -1;
  }
  alpn_.clear();
  if (TryNextAddress()) {
    return state_ == State::kTlsHandshake ? ContinueTlsHandshake() : IoStatus::kWantWrite;
  }
  return Fail(last_tls_error_);
}

TlsSocket::IoStatus TlsSocket::SkipToNextAddress(const std::string& reason) {
  if (state_ != State::kTcpConnecting && state_ != State::kTlsHandshake) {
    if (error_.empty()) error_ = "SkipToNextAddress called outside the connecting phases";
    return IoStatus::kError;
  }
  // The skip reason is not a TLS error: keep an earlier address's handshake
  // failure (the more informative one) as the attempt's final error.
  std::string earlier_tls_error = last_tls_error_;
  const IoStatus st = HandleTlsFailure(reason);
  if (st != IoStatus::kError) last_tls_error_ = std::move(earlier_tls_error);
  return st;
}

bool TlsSocket::PeerMatchesHost(const std::string& host) const {
  if (!verify_peer_) return true;
  if (ssl_ == nullptr || state_ != State::kConnected) return false;
  X509* cert = SSL_get_peer_certificate(ssl_);
  if (cert == nullptr) return false;
  const bool ok = CertMatchesName(cert, host);
  X509_free(cert);
  return ok;
}

std::string WithoutRootDot(std::string name) {
  // "127.0.0.1." is not an IP literal (upstream treats it as a DNS name), so
  // keep its dot rather than turning it into one.
  if (name.size() > 1 && name.back() == '.' && !IsIpLiteral(name.substr(0, name.size() - 1))) {
    name.pop_back();
  }
  return name;
}

std::string AuthorityHost(const std::string& authority) {
  if (!authority.empty() && authority[0] == '[') {
    const size_t close = authority.find(']');
    return close == std::string::npos ? authority : authority.substr(1, close - 1);
  }
  const size_t colon = authority.find(':');
  if (colon != std::string::npos && authority.find(':', colon + 1) == std::string::npos) {
    return authority.substr(0, colon);
  }
  return authority;
}

TlsSocket::IoStatus TlsSocket::ContinueConnect() {
  switch (state_) {
    case State::kTcpConnecting:
      return CheckTcpConnected();
    case State::kTlsHandshake:
      return ContinueTlsHandshake();
    case State::kConnected:
      return IoStatus::kOk;
    default:
      error_ = error_.empty() ? "ContinueConnect on unconnected socket" : error_;
      return IoStatus::kError;
  }
}

short TlsSocket::DesiredPollEvents() const { return desired_events_; }

TlsSocket::IoStatus TlsSocket::MapSslError(int ssl_error, int syscall_errno, const char* op) {
  switch (ssl_error) {
    case SSL_ERROR_WANT_READ:
      return IoStatus::kWantRead;
    case SSL_ERROR_WANT_WRITE:
      return IoStatus::kWantWrite;
    case SSL_ERROR_ZERO_RETURN:
      return IoStatus::kEof;
    case SSL_ERROR_SYSCALL:
      error_ = syscall_errno != 0 ? std::string(op) + " failed: " + std::strerror(syscall_errno)
                                  : std::string(op) + " failed: connection closed abruptly by peer";
      return IoStatus::kError;
    default:
      error_ = std::string(op) + " failed: " + SslErrorQueueString();
      return IoStatus::kError;
  }
}

TlsSocket::IoStatus TlsSocket::Read(void* buf, size_t len, size_t* n) {
  *n = 0;
  if (state_ != State::kConnected) {
    error_ = "Read on socket that is not connected";
    return IoStatus::kError;
  }
  ERR_clear_error();
  size_t nread = 0;
  const int rc = SSL_read_ex(ssl_, buf, len, &nread);
  if (rc == 1) {
    *n = nread;
    return IoStatus::kOk;
  }
  const int saved_errno = errno;  // before SSL_get_error, which may clobber it
  return MapSslError(SSL_get_error(ssl_, rc), saved_errno, "SSL_read");
}

TlsSocket::IoStatus TlsSocket::Write(const void* buf, size_t len, size_t* n) {
  *n = 0;
  if (state_ != State::kConnected) {
    error_ = "Write on socket that is not connected";
    return IoStatus::kError;
  }
  ERR_clear_error();
  size_t nwritten = 0;
  const int rc = SSL_write_ex(ssl_, buf, len, &nwritten);
  if (rc == 1) {
    *n = nwritten;
    return IoStatus::kOk;
  }
  const int saved_errno = errno;  // before SSL_get_error, which may clobber it
  return MapSslError(SSL_get_error(ssl_, rc), saved_errno, "SSL_write");
}

TlsSocket::IoStatus TlsSocket::Fail(const std::string& message) {
  error_ = message;  // copy first: `message` may alias last_tls_error_
  last_tls_error_.clear();
  state_ = State::kFailed;
  desired_events_ = 0;
  if (ssl_ != nullptr) {
    SSL_free(ssl_);
    ssl_ = nullptr;
  }
  if (ssl_ctx_ != nullptr) {
    SSL_CTX_free(ssl_ctx_);
    ssl_ctx_ = nullptr;
  }
  if (fd_ >= 0) {
    close(fd_);
    fd_ = -1;
  }
  addresses_.clear();
  address_lens_.clear();
  next_address_ = 0;
  return IoStatus::kError;
}

void TlsSocket::Close(bool graceful) {
  if (ssl_ != nullptr) {
    // Best-effort, one try; skipped on abortive close (pending SSL operation).
    if (graceful && state_ == State::kConnected) SSL_shutdown(ssl_);
    SSL_free(ssl_);
    ssl_ = nullptr;
  }
  if (ssl_ctx_ != nullptr) {
    SSL_CTX_free(ssl_ctx_);
    ssl_ctx_ = nullptr;
  }
  if (fd_ >= 0) {
    close(fd_);
    fd_ = -1;
  }
  addresses_.clear();
  address_lens_.clear();
  next_address_ = 0;
  last_tls_error_.clear();
  if (state_ != State::kFailed) state_ = State::kClosed;
  desired_events_ = 0;
}

}  // namespace internal
}  // namespace egrpc
