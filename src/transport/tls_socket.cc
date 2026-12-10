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

#include <cctype>
#include <cerrno>
#include <climits>
#include <cstring>
#include <memory>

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

// --- Ports of upstream v1.85.4 ssl_transport_security.cc / ssl_utils.cc ---

// looks_like_ip_address(): any ':' (IPv6), or a dotted quad.
bool LooksLikeIpAddress(const std::string& name) {
  size_t dot_count = 0;
  size_t num_size = 0;
  for (char c : name) {
    if (c == ':') return true;
    if (c >= '0' && c <= '9') {
      if (num_size > 3) return false;
      ++num_size;
    } else if (c == '.') {
      if (dot_count > 3 || num_size == 0) return false;
      ++dot_count;
      num_size = 0;
    } else {
      return false;
    }
  }
  return dot_count >= 3 && num_size != 0;
}

// ASCII-only, like absl::EqualsIgnoreCase (never locale-dependent).
char AsciiLowerChar(char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c | 0x20) : c; }

bool EqualsIgnoreCase(const std::string& a, const std::string& b) {
  if (a.size() != b.size()) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    if (AsciiLowerChar(a[i]) != AsciiLowerChar(b[i])) return false;
  }
  return true;
}

// does_entry_match_name(): a terminal '.' is dropped from both sides; exact
// (case-insensitive) match, or a whole left-most "*." label covering exactly
// one label of a name with at least two more labels.
bool DoesEntryMatchName(std::string entry, std::string name) {
  if (entry.empty() || name.empty()) return false;
  if (name.back() == '.') name.pop_back();
  if (entry.back() == '.') {
    entry.pop_back();
    if (entry.empty()) return false;
  }
  if (EqualsIgnoreCase(name, entry)) return true;
  if (entry.front() != '*') return false;
  if (entry.size() < 3 || entry[1] != '.') return false;
  const size_t name_subdomain_pos = name.find('.');
  if (name_subdomain_pos == std::string::npos) return false;
  if (name_subdomain_pos >= name.size() - 2) return false;
  std::string name_subdomain = name.substr(name_subdomain_pos + 1);
  entry.erase(0, 2);
  const size_t dot = name_subdomain.find('.');
  if (dot == std::string::npos || dot == name_subdomain.size() - 1) return false;
  if (name_subdomain.back() == '.') name_subdomain.pop_back();
  return !entry.empty() && EqualsIgnoreCase(name_subdomain, entry);
}

struct OpenSslFree {
  void operator()(unsigned char* p) const { OPENSSL_free(p); }
};
struct GeneralNamesFree {
  void operator()(GENERAL_NAMES* p) const { GENERAL_NAMES_free(p); }
};

// False if the string cannot be converted (upstream then fails the whole
// peer construction, i.e. the handshake).
bool Asn1ToUtf8(const ASN1_STRING* str, std::string* out) {
  unsigned char* raw = nullptr;
  const int n = ASN1_STRING_to_UTF8(&raw, str);
  if (n < 0) return false;
  std::unique_ptr<unsigned char, OpenSslFree> utf8(raw);
  out->assign(reinterpret_cast<const char*>(utf8.get()), static_cast<size_t>(n));
  return true;
}

// Extracts subject CN and all SANs from `cert` once at handshake completion.
// Sets `valid = false` if any CN or SAN entry cannot be decoded (matching
// upstream's peer construction failure).
PeerCertNames ExtractPeerCertNames(X509* cert) {
  PeerCertNames out;
  if (cert == nullptr) return out;

  // Upstream builds the whole peer first: an undecodable first CN fails the
  // handshake even when a SAN would match.
  if (X509_NAME* subject = X509_get_subject_name(cert)) {
    const int cn_index = X509_NAME_get_index_by_NID(subject, NID_commonName, -1);
    if (cn_index >= 0) {
      const X509_NAME_ENTRY* cn_entry = X509_NAME_get_entry(subject, cn_index);
      if (cn_entry == nullptr || !Asn1ToUtf8(X509_NAME_ENTRY_get_data(cn_entry), &out.cn)) {
        return out;
      }
      out.has_cn = true;
    }
  }

  std::unique_ptr<GENERAL_NAMES, GeneralNamesFree> names(
      static_cast<GENERAL_NAMES*>(X509_get_ext_d2i(cert, NID_subject_alt_name, nullptr, nullptr)));
  if (names != nullptr) {
    const int count = sk_GENERAL_NAME_num(names.get());
    out.sans.reserve(count > 0 ? static_cast<size_t>(count) : 0);
    for (int i = 0; i < count; ++i) {
      const GENERAL_NAME* gn = sk_GENERAL_NAME_value(names.get(), i);
      std::string entry;
      if (gn->type == GEN_DNS || gn->type == GEN_EMAIL || gn->type == GEN_URI) {
        const ASN1_STRING* str = gn->type == GEN_DNS     ? gn->d.dNSName
                                 : gn->type == GEN_EMAIL ? gn->d.rfc822Name
                                                         : gn->d.uniformResourceIdentifier;
        if (!Asn1ToUtf8(str, &entry)) return out;
      } else if (gn->type == GEN_IPADD) {
        const int len = ASN1_STRING_length(gn->d.iPAddress);
        if (len != 4 && len != 16) return out;
        char buf[INET6_ADDRSTRLEN];
        if (inet_ntop(len == 4 ? AF_INET : AF_INET6, ASN1_STRING_get0_data(gn->d.iPAddress), buf,
                      sizeof(buf)) == nullptr) {
          return out;
        }
        entry = buf;
      } else {
        entry = "other types of SAN";
      }
      out.sans.push_back(std::move(entry));
    }
  }
  out.valid = true;
  return out;
}

// grpc_ssl_host_matches_name() + tsi_ssl_peer_matches_name() over cached peer
// names (zero OpenSSL calls or ASN.1 decoding on per-call authority checks).
bool PeerNamesMatchHost(const PeerCertNames& cert_names, const std::string& peer_name) {
  if (!cert_names.valid) return false;
  std::string name = peer_name;
  const size_t zone = name.find('%');
  if (zone != std::string::npos) name.erase(zone);
  if (name.empty()) return false;
  const bool like_ip = LooksLikeIpAddress(name);

  for (const std::string& entry : cert_names.sans) {
    const bool ok = like_ip ? (!entry.empty() && name == entry) : DoesEntryMatchName(entry, name);
    if (ok) return true;
  }
  if (!cert_names.sans.empty() || like_ip || !cert_names.has_cn) return false;
  return DoesEntryMatchName(cert_names.cn, name);
}

int SocketExIndex() {
  static const int idx = SSL_get_ex_new_index(0, nullptr, nullptr, nullptr, nullptr);
  return idx;
}

int OnNewSessionCallback(SSL* ssl, SSL_SESSION* sess) {
  const int idx = SocketExIndex();
  if (idx < 0) return 0;
  auto* sock = static_cast<TlsSocket*>(SSL_get_ex_data(ssl, idx));
  if (sock == nullptr) return 0;
  return sock->OnSessionTicket(sess);
}

bool PemEndOfInput() {
  const unsigned long e = ERR_peek_last_error();  // NOLINT(runtime/int)
  return e == 0 || (ERR_GET_LIB(e) == ERR_LIB_PEM && ERR_GET_REASON(e) == PEM_R_NO_START_LINE);
}

}  // namespace

// --- TlsClientContext --------------------------------------------------------

TlsClientContext::~TlsClientContext() {
  ClearSession();
  if (ssl_ctx_ != nullptr) {
    SSL_CTX_free(ssl_ctx_);
    ssl_ctx_ = nullptr;
  }
}

void TlsClientContext::StoreSession(SSL_SESSION* sess) {
  if (cached_session_ != nullptr) SSL_SESSION_free(cached_session_);
  cached_session_ = sess;
}

SSL_SESSION* TlsClientContext::TakeSession() {
  SSL_SESSION* s = cached_session_;
  cached_session_ = nullptr;
  return s;
}

void TlsClientContext::ClearSession() {
  if (cached_session_ != nullptr) {
    SSL_SESSION_free(cached_session_);
    cached_session_ = nullptr;
  }
}

bool TlsClientContext::Init(const TlsConfig& config, std::string* error) {
  if (ssl_ctx_ != nullptr) return true;
  auto fail = [&](std::string msg) {
    if (ssl_ctx_ != nullptr) {
      SSL_CTX_free(ssl_ctx_);
      ssl_ctx_ = nullptr;
    }
    if (error != nullptr) *error = std::move(msg);
    return false;
  };

  ssl_ctx_ = SSL_CTX_new(TLS_client_method());
  if (ssl_ctx_ == nullptr) {
    return fail("SSL_CTX_new failed: " + SslErrorQueueString());
  }
  if (SSL_CTX_set_min_proto_version(ssl_ctx_, TLS1_2_VERSION) != 1) {
    return fail("failed to set TLS 1.2 minimum: " + SslErrorQueueString());
  }
  if (SSL_CTX_set_cipher_list(ssl_ctx_, kTls12CipherList) != 1) {
    return fail("failed to set TLS 1.2 cipher list: " + SslErrorQueueString());
  }
  SSL_CTX_set_options(ssl_ctx_, SSL_OP_NO_RENEGOTIATION);
  SSL_CTX_set_default_passwd_cb(ssl_ctx_, NoPassphrase);
  SSL_CTX_set_mode(ssl_ctx_, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
  SSL_CTX_set_session_cache_mode(ssl_ctx_,
                                 SSL_SESS_CACHE_CLIENT | SSL_SESS_CACHE_NO_INTERNAL_STORE);
  SSL_CTX_sess_set_new_cb(ssl_ctx_, &OnNewSessionCallback);
  if (SSL_CTX_set_alpn_protos(ssl_ctx_, kAlpnH2, sizeof(kAlpnH2)) != 0) {
    return fail("failed to set ALPN protocols: " + SslErrorQueueString());
  }

  verify_peer_ = !config.insecure_skip_verify_for_testing_only;
  if (verify_peer_) {
    SSL_CTX_set_verify(ssl_ctx_, SSL_VERIFY_PEER, nullptr);
    if (!config.ca_bundle_pem.empty()) {
      BIO* bio = NewPemBio(config.ca_bundle_pem);
      if (bio == nullptr) return fail("failed to allocate BIO for CA bundle");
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
      std::string err_msg;
      if (!clean_end) err_msg = "malformed certificate in CA bundle PEM: " + SslErrorQueueString();
      ERR_clear_error();
      BIO_free(bio);
      if (!clean_end) return fail(std::move(err_msg));
      if (added == 0) return fail("CA bundle PEM contained no certificates");
    } else if (!config.ca_bundle_path.empty()) {
      if (SSL_CTX_load_verify_locations(ssl_ctx_, config.ca_bundle_path.c_str(), nullptr) != 1) {
        return fail("failed to load CA bundle '" + config.ca_bundle_path +
                    "': " + SslErrorQueueString());
      }
    } else if (SSL_CTX_set_default_verify_paths(ssl_ctx_) != 1) {
      return fail("failed to load system default CA paths: " + SslErrorQueueString());
    }
  } else {
    SSL_CTX_set_verify(ssl_ctx_, SSL_VERIFY_NONE, nullptr);
  }

  const bool have_paths = !config.client_cert_path.empty() || !config.client_key_path.empty();
  const bool have_pem = !config.client_cert_chain_pem.empty() || !config.client_key_pem.empty();
  if (have_paths && have_pem) {
    return fail(
        "mTLS client identity must be given either as file paths or as in-memory PEM, not both");
  }
  if (have_pem) {
    std::string pem_err;
    if (!LoadClientIdentityPem(config, &pem_err)) return fail(std::move(pem_err));
    return true;
  }
  if (have_paths) {
    if (config.client_cert_path.empty() || config.client_key_path.empty()) {
      return fail("mTLS config requires both client_cert_path and client_key_path");
    }
    if (SSL_CTX_use_certificate_chain_file(ssl_ctx_, config.client_cert_path.c_str()) != 1) {
      return fail("failed to load client certificate '" + config.client_cert_path +
                  "': " + SslErrorQueueString());
    }
    if (SSL_CTX_use_PrivateKey_file(ssl_ctx_, config.client_key_path.c_str(), SSL_FILETYPE_PEM) !=
        1) {
      return fail("failed to load client key '" + config.client_key_path +
                  "': " + SslErrorQueueString());
    }
    if (SSL_CTX_check_private_key(ssl_ctx_) != 1) {
      return fail("client certificate and key do not match: " + SslErrorQueueString());
    }
  }
  return true;
}

bool TlsClientContext::LoadClientIdentityPem(const TlsConfig& config, std::string* error) {
  auto fail = [&](std::string msg) {
    if (error != nullptr) *error = std::move(msg);
    return false;
  };
  if (config.client_cert_chain_pem.empty() || config.client_key_pem.empty()) {
    return fail("mTLS config requires both client_cert_chain_pem and client_key_pem");
  }

  BIO* bio = NewPemBio(config.client_cert_chain_pem);
  if (bio == nullptr) return fail("failed to allocate BIO for client certificate chain");
  ERR_clear_error();
  X509* leaf = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
  if (leaf == nullptr) {
    BIO_free(bio);
    return fail("client certificate chain PEM contained no certificate: " + SslErrorQueueString());
  }
  const int leaf_ok = SSL_CTX_use_certificate(ssl_ctx_, leaf);
  X509_free(leaf);
  if (leaf_ok != 1) {
    BIO_free(bio);
    return fail("failed to use client certificate: " + SslErrorQueueString());
  }
  for (;;) {
    X509* cert = PEM_read_bio_X509(bio, nullptr, nullptr, nullptr);
    if (cert == nullptr) break;
    const int ok = SSL_CTX_add1_chain_cert(ssl_ctx_, cert);
    X509_free(cert);
    if (ok != 1) {
      BIO_free(bio);
      return fail("failed to add client chain certificate: " + SslErrorQueueString());
    }
  }
  BIO_free(bio);
  if (!PemEndOfInput()) {
    return fail("malformed certificate in client certificate chain PEM: " + SslErrorQueueString());
  }
  ERR_clear_error();  // expected PEM_R_NO_START_LINE after the last certificate

  bio = NewPemBio(config.client_key_pem);
  if (bio == nullptr) return fail("failed to allocate BIO for client key");
  EVP_PKEY* key = PEM_read_bio_PrivateKey(bio, nullptr, NoPassphrase, nullptr);
  BIO_free(bio);
  if (key == nullptr) return fail("failed to parse client key PEM: " + SslErrorQueueString());
  const int key_ok = SSL_CTX_use_PrivateKey(ssl_ctx_, key);
  EVP_PKEY_free(key);
  if (key_ok != 1) return fail("failed to use client key: " + SslErrorQueueString());
  if (SSL_CTX_check_private_key(ssl_ctx_) != 1) {
    return fail("client certificate and key do not match: " + SslErrorQueueString());
  }
  return true;
}

// --- TlsSocket ---------------------------------------------------------------

TlsSocket::~TlsSocket() { Close(); }

int TlsSocket::OnSessionTicket(SSL_SESSION* sess) {
  // Only cache sessions when backed by a reusable channel context.
  if (sess == nullptr || ctx_ == nullptr || owned_ctx_ != nullptr) return 0;
  if (state_ == State::kConnected) {
    // Post-handshake TLS 1.3 NewSessionTicket after chain/hostname/ALPN passed.
    ctx_->StoreSession(sess);
    return 1;
  }
  if (state_ == State::kTlsHandshake) {
    // Hold until hostname and ALPN verification succeed in ContinueTlsHandshake.
    if (pending_session_ != nullptr) SSL_SESSION_free(pending_session_);
    pending_session_ = sess;
    return 1;
  }
  return 0;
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
                             const TlsConfig& config, TlsClientContext* reusable_ctx) {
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
  session_reused_ = false;
  peer_names_ = PeerCertNames{};

  if (reusable_ctx != nullptr) {
    if (!reusable_ctx->Init(config, &error_)) {
      Fail(error_);
      return false;
    }
    ctx_ = reusable_ctx;
  } else {
    owned_ctx_ = std::make_unique<TlsClientContext>();
    if (!owned_ctx_->Init(config, &error_)) {
      Fail(error_);
      return false;
    }
    ctx_ = owned_ctx_.get();
  }
  verify_peer_ = ctx_->verify_peer();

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
    ssl_ = SSL_new(ctx_->ssl_ctx());
    if (ssl_ == nullptr) return Fail("SSL_new failed: " + SslErrorQueueString());
    const int ex_idx = SocketExIndex();
    if (ex_idx >= 0) {
      if (SSL_set_ex_data(ssl_, ex_idx, this) != 1) ERR_clear_error();
    }
    if (SSL_set_fd(ssl_, fd_) != 1) return Fail("SSL_set_fd failed: " + SslErrorQueueString());
    SSL_set_connect_state(ssl_);
    // Attempt TLS session resumption when backed by a reusable channel context.
    // TakeSession() consumes the single-use ticket so a rejected ticket can
    // never poison a subsequent retry (even on address fallback).
    if (ex_idx >= 0 && owned_ctx_ == nullptr && ctx_ != nullptr) {
      if (SSL_SESSION* sess = ctx_->TakeSession()) {
        if (SSL_set_session(ssl_, sess) != 1) ERR_clear_error();
        SSL_SESSION_free(sess);
      }
    }
    // Like upstream, OpenSSL verifies only the chain; the peer name is
    // checked after the handshake by the upstream-equivalent matcher. No SNI
    // for names that look like IP addresses (upstream looks_like_ip_address).
    if (!LooksLikeIpAddress(tls_name_) && SSL_set_tlsext_host_name(ssl_, tls_name_.c_str()) != 1) {
      return Fail("failed to set SNI host name: " + SslErrorQueueString());
    }
  }

  ERR_clear_error();
  const int rc = SSL_connect(ssl_);
  if (rc == 1) {
    if (verify_peer_) {
      // Defense in depth: SSL_VERIFY_PEER already aborts on a bad chain.
      if (SSL_get_verify_result(ssl_) != X509_V_OK) {
        return HandleTlsFailure("TLS handshake with '" + host_ +
                                "' failed: certificate verification failed");
      }
      X509* cert = SSL_get_peer_certificate(ssl_);
      peer_names_ = ExtractPeerCertNames(cert);
      X509_free(cert);
      if (!PeerNamesMatchHost(peer_names_, tls_name_)) {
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
    session_reused_ = (SSL_session_reused(ssl_) == 1);
    state_ = State::kConnected;
    // Promote any session ticket captured during handshake now that chain,
    // hostname, and ALPN verification have all succeeded.
    if (pending_session_ != nullptr) {
      if (owned_ctx_ == nullptr && ctx_ != nullptr) {
        ctx_->StoreSession(pending_session_);
      } else {
        SSL_SESSION_free(pending_session_);
      }
      pending_session_ = nullptr;
    } else if (owned_ctx_ == nullptr && ctx_ != nullptr && session_reused_ &&
               SSL_version(ssl_) < TLS1_3_VERSION) {
      // TLS 1.2 resumed handshakes do not always fire a new-session callback;
      // retain the resumed session so subsequent reconnects can resume too.
      if (SSL_SESSION* s = SSL_get1_session(ssl_)) ctx_->StoreSession(s);
    }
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
  // Per-attempt teardown only: ctx_ and the remaining addresses survive.
  if (pending_session_ != nullptr) {
    SSL_SESSION_free(pending_session_);
    pending_session_ = nullptr;
  }
  peer_names_ = PeerCertNames{};
  session_reused_ = false;
  if (ssl_ != nullptr) {
    const int ex_idx = SocketExIndex();
    if (ex_idx >= 0) SSL_set_ex_data(ssl_, ex_idx, nullptr);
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
  return PeerNamesMatchHost(peer_names_, host);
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
    // Upstream SplitHostPort: "[host]" or "[host]:port", where the bracketed
    // host must contain ':' (an IPv6 literal); anything else is malformed.
    const size_t close = authority.find(']');
    if (close == std::string::npos) return {};
    if (close + 1 < authority.size() && authority[close + 1] != ':') return {};
    std::string host = authority.substr(1, close - 1);
    if (host.find(':') == std::string::npos) return {};
    return host;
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
      ERR_clear_error();
      return IoStatus::kEof;
    case SSL_ERROR_SYSCALL:
      ERR_clear_error();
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
  if (ERR_peek_error() != 0) ERR_clear_error();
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
  if (ERR_peek_error() != 0) ERR_clear_error();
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
  if (pending_session_ != nullptr) {
    SSL_SESSION_free(pending_session_);
    pending_session_ = nullptr;
  }
  peer_names_ = PeerCertNames{};
  session_reused_ = false;
  if (ssl_ != nullptr) {
    const int ex_idx = SocketExIndex();
    if (ex_idx >= 0) SSL_set_ex_data(ssl_, ex_idx, nullptr);
    SSL_free(ssl_);
    ssl_ = nullptr;
  }
  ctx_ = nullptr;
  owned_ctx_.reset();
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
  if (pending_session_ != nullptr) {
    SSL_SESSION_free(pending_session_);
    pending_session_ = nullptr;
  }
  peer_names_ = PeerCertNames{};
  session_reused_ = false;
  if (ssl_ != nullptr) {
    const int ex_idx = SocketExIndex();
    if (ex_idx >= 0) SSL_set_ex_data(ssl_, ex_idx, nullptr);
    // Best-effort, one try; skipped on abortive close (pending SSL operation).
    if (graceful && state_ == State::kConnected) SSL_shutdown(ssl_);
    SSL_free(ssl_);
    ssl_ = nullptr;
  }
  ctx_ = nullptr;
  owned_ctx_.reset();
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
