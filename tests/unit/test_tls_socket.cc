// egrpc — unit tests for TlsSocket configuration and address fallback
// (design §4.1): in-memory mTLS identity loading (TlsConfig
// client_cert_chain_pem / client_key_pem) and SkipToNextAddress /
// remaining_addresses / address_count, in-memory CA bundle parsing, and
// AuthorityHost(). Loopback only: listeners accept TCP
// via the kernel backlog but never speak TLS, so handshakes stay pending.
// Suite "tls_socket".

#include <arpa/inet.h>
#include <netinet/in.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "core/channel_impl.h"
#include "doctest/doctest.h"
#include "transport/tls_socket.h"

namespace {

using egrpc::internal::AuthorityHost;
using egrpc::internal::ResolvedAddress;
using egrpc::internal::TlsConfig;
using egrpc::internal::TlsSocket;

struct Identity {
  std::string cert_pem;
  std::string key_pem;
};

std::string BioToString(BIO* bio) {
  char* data = nullptr;
  const long len = BIO_get_mem_data(bio, &data);  // NOLINT(runtime/int)
  std::string out(data, static_cast<size_t>(len));
  BIO_free(bio);
  return out;
}

// Self-signed P-256 certificate + PEM key; `key_passphrase` encrypts the key.
Identity MakeIdentity(const char* cn, const char* key_passphrase = nullptr) {
  Identity id;
  EVP_PKEY* pkey = EVP_EC_gen("P-256");
  REQUIRE(pkey != nullptr);
  X509* x = X509_new();
  REQUIRE(x != nullptr);
  X509_set_version(x, 2);
  ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
  X509_gmtime_adj(X509_getm_notBefore(x), 0);
  X509_gmtime_adj(X509_getm_notAfter(x), 3600);
  X509_set_pubkey(x, pkey);
  X509_NAME* name = X509_get_subject_name(x);
  X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(cn),
                             -1, -1, 0);
  X509_set_issuer_name(x, name);
  REQUIRE(X509_sign(x, pkey, EVP_sha256()) > 0);

  BIO* cert_bio = BIO_new(BIO_s_mem());
  REQUIRE(PEM_write_bio_X509(cert_bio, x) == 1);
  id.cert_pem = BioToString(cert_bio);

  BIO* key_bio = BIO_new(BIO_s_mem());
  if (key_passphrase != nullptr) {
    REQUIRE(PEM_write_bio_PrivateKey(key_bio, pkey, EVP_aes_128_cbc(),
                                     reinterpret_cast<const unsigned char*>(key_passphrase),
                                     static_cast<int>(std::strlen(key_passphrase)), nullptr,
                                     nullptr) == 1);
  } else {
    REQUIRE(PEM_write_bio_PrivateKey(key_bio, pkey, nullptr, nullptr, 0, nullptr, nullptr) == 1);
  }
  id.key_pem = BioToString(key_bio);

  X509_free(x);
  EVP_PKEY_free(pkey);
  return id;
}

// A loopback TCP listener that never accepts: connects complete through the
// kernel backlog, then the TLS handshake waits forever for a ServerHello.
class SilentListener {
 public:
  SilentListener() {
    fd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    REQUIRE(fd_ >= 0);
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = 0;
    REQUIRE(bind(fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0);
    REQUIRE(listen(fd_, 8) == 0);
    socklen_t len = sizeof(sa);
    REQUIRE(getsockname(fd_, reinterpret_cast<sockaddr*>(&sa), &len) == 0);
    addr_.len = sizeof(sockaddr_in);
    std::memcpy(&addr_.addr, &sa, sizeof(sa));
  }
  ~SilentListener() { close(fd_); }
  SilentListener(const SilentListener&) = delete;
  SilentListener& operator=(const SilentListener&) = delete;

  const ResolvedAddress& address() const { return addr_; }

 private:
  int fd_ = -1;
  ResolvedAddress addr_;
};

TlsConfig InsecureConfig() {
  TlsConfig c;
  c.insecure_skip_verify_for_testing_only = true;
  return c;
}

bool Connecting(const TlsSocket& s) {
  return s.state() == TlsSocket::State::kTcpConnecting ||
         s.state() == TlsSocket::State::kTlsHandshake;
}

// Polls for the socket's desired events (bounded), then advances it.
TlsSocket::IoStatus PollAndContinue(TlsSocket& s) {
  pollfd p{};
  p.fd = s.fd();
  p.events = s.DesiredPollEvents();
  poll(&p, 1, (p.events & POLLOUT) != 0 ? 2000 : 50);
  return s.ContinueConnect();
}

bool Contains(const std::string& haystack, const char* needle) {
  return haystack.find(needle) != std::string::npos;
}

uint16_t PortOf(const ResolvedAddress& ra) {
  sockaddr_in sin{};
  std::memcpy(&sin, &ra.addr, sizeof(sin));
  return ntohs(sin.sin_port);
}

// Verification on, trusting only `ca_bundle_pem`.
TlsConfig CaBundleConfig(const std::string& ca_bundle_pem) {
  TlsConfig c;
  c.ca_bundle_pem = ca_bundle_pem;
  return c;
}

constexpr char kGarbageCert[] = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";

// Self-signed P-256 server identity with subject CN `cn` and, unless `san`
// is null, a subjectAltName extension (OpenSSL config syntax, e.g.
// "IP:127.0.0.1" or "DNS:a.example,DNS:b.example"). Trusted directly as its
// own CA by the client in the name-check tests. `raw_san`, when set, is
// encoded as the subjectAltName extension verbatim instead (for entries the
// config syntax cannot express, such as a malformed IP address).
// `cn_type` is the ASN.1 type of the CN value (default: an ASCII string
// OpenSSL encodes as usual; e.g. V_ASN1_BIT_STRING for an undecodable CN).
Identity MakeServerIdentity(const char* cn, const char* san, const GENERAL_NAMES* raw_san = nullptr,
                            int cn_type = MBSTRING_ASC) {
  Identity id;
  EVP_PKEY* pkey = EVP_EC_gen("P-256");
  REQUIRE(pkey != nullptr);
  X509* x = X509_new();
  REQUIRE(x != nullptr);
  X509_set_version(x, 2);
  ASN1_INTEGER_set(X509_get_serialNumber(x), 7);
  X509_gmtime_adj(X509_getm_notBefore(x), -60);
  X509_gmtime_adj(X509_getm_notAfter(x), 3600);
  X509_set_pubkey(x, pkey);
  X509_NAME* name = X509_get_subject_name(x);
  REQUIRE(X509_NAME_add_entry_by_txt(name, "CN", cn_type,
                                     reinterpret_cast<const unsigned char*>(cn), -1, -1, 0) == 1);
  X509_set_issuer_name(x, name);
  X509V3_CTX v3;
  X509V3_set_ctx_nodb(&v3);
  X509V3_set_ctx(&v3, x, x, nullptr, nullptr, 0);
  X509_EXTENSION* bc = X509V3_EXT_conf_nid(nullptr, &v3, NID_basic_constraints, "critical,CA:TRUE");
  REQUIRE(bc != nullptr);
  REQUIRE(X509_add_ext(x, bc, -1) == 1);
  X509_EXTENSION_free(bc);
  if (san != nullptr) {
    X509_EXTENSION* ext = X509V3_EXT_conf_nid(nullptr, &v3, NID_subject_alt_name, san);
    REQUIRE(ext != nullptr);
    REQUIRE(X509_add_ext(x, ext, -1) == 1);
    X509_EXTENSION_free(ext);
  }
  if (raw_san != nullptr) {
    REQUIRE(X509_add1_ext_i2d(x, NID_subject_alt_name, const_cast<GENERAL_NAMES*>(raw_san), 0,
                              X509V3_ADD_DEFAULT) == 1);
  }
  REQUIRE(X509_sign(x, pkey, EVP_sha256()) > 0);

  BIO* cert_bio = BIO_new(BIO_s_mem());
  REQUIRE(PEM_write_bio_X509(cert_bio, x) == 1);
  id.cert_pem = BioToString(cert_bio);
  BIO* key_bio = BIO_new(BIO_s_mem());
  REQUIRE(PEM_write_bio_PrivateKey(key_bio, pkey, nullptr, nullptr, 0, nullptr, nullptr) == 1);
  id.key_pem = BioToString(key_bio);
  X509_free(x);
  EVP_PKEY_free(pkey);
  return id;
}

// subjectAltName [DNS:localhost, IP:<`ip_len` bytes of 127.0.0.1...>].
// The caller frees the result with GENERAL_NAMES_free.
GENERAL_NAMES* LocalhostSanWithIpOfLength(int ip_len) {
  GENERAL_NAMES* names = GENERAL_NAMES_new();
  REQUIRE(names != nullptr);
  GENERAL_NAME* dns = GENERAL_NAME_new();
  ASN1_IA5STRING* dns_str = ASN1_IA5STRING_new();
  REQUIRE(ASN1_STRING_set(dns_str, "localhost", -1) == 1);
  GENERAL_NAME_set0_value(dns, GEN_DNS, dns_str);
  REQUIRE(sk_GENERAL_NAME_push(names, dns) > 0);
  GENERAL_NAME* ip = GENERAL_NAME_new();
  ASN1_OCTET_STRING* ip_str = ASN1_OCTET_STRING_new();
  const unsigned char bytes[] = {127, 0, 0, 1, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9};
  REQUIRE(ip_len <= static_cast<int>(sizeof(bytes)));
  REQUIRE(ASN1_OCTET_STRING_set(ip_str, bytes, ip_len) == 1);
  GENERAL_NAME_set0_value(ip, GEN_IPADD, ip_str);
  REQUIRE(sk_GENERAL_NAME_push(names, ip) > 0);
  return names;
}

// Loopback TLS server (ALPN h2) presenting `id`: completes handshakes, then
// reads and discards until the client closes. Never speaks HTTP/2 (the
// name-check tests only need the TLS layer). Connections are served one at
// a time on a background thread with SIGPIPE blocked.
class LoopbackTlsServer {
 public:
  explicit LoopbackTlsServer(const Identity& id) {
    ctx_ = SSL_CTX_new(TLS_server_method());
    REQUIRE(ctx_ != nullptr);
    BIO* cb = BIO_new_mem_buf(id.cert_pem.data(), static_cast<int>(id.cert_pem.size()));
    X509* cert = PEM_read_bio_X509(cb, nullptr, nullptr, nullptr);
    BIO_free(cb);
    REQUIRE(cert != nullptr);
    BIO* kb = BIO_new_mem_buf(id.key_pem.data(), static_cast<int>(id.key_pem.size()));
    EVP_PKEY* key = PEM_read_bio_PrivateKey(kb, nullptr, nullptr, nullptr);
    BIO_free(kb);
    REQUIRE(key != nullptr);
    REQUIRE(SSL_CTX_use_certificate(ctx_, cert) == 1);
    REQUIRE(SSL_CTX_use_PrivateKey(ctx_, key) == 1);
    X509_free(cert);
    EVP_PKEY_free(key);
    SSL_CTX_set_alpn_select_cb(ctx_, AlpnSelectH2, nullptr);

    fd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    REQUIRE(fd_ >= 0);
    const int one = 1;
    setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    REQUIRE(bind(fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0);
    REQUIRE(listen(fd_, 8) == 0);
    socklen_t len = sizeof(sa);
    REQUIRE(getsockname(fd_, reinterpret_cast<sockaddr*>(&sa), &len) == 0);
    addr_.len = sizeof(sockaddr_in);
    std::memcpy(&addr_.addr, &sa, sizeof(sa));
    thread_ = std::thread([this] { Run(); });
  }
  ~LoopbackTlsServer() {
    stop_.store(true);
    thread_.join();
    close(fd_);
    SSL_CTX_free(ctx_);
  }
  LoopbackTlsServer(const LoopbackTlsServer&) = delete;
  LoopbackTlsServer& operator=(const LoopbackTlsServer&) = delete;

  const ResolvedAddress& address() const { return addr_; }

  // SNI host name sent by the latest completed handshake ("" if none),
  // waiting up to 2 s for the server side of the handshake to finish.
  std::string WaitForSni() {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait_for(lock, std::chrono::seconds(2), [this] { return handshakes_ > 0; });
    return last_sni_;
  }

 private:
  static int AlpnSelectH2(SSL*, const unsigned char** out, unsigned char* outlen,
                          const unsigned char* in, unsigned int inlen, void*) {
    for (unsigned int i = 0; i < inlen;) {
      const unsigned int n = in[i];
      if (n == 2 && i + 1 + n <= inlen && std::memcmp(in + i + 1, "h2", 2) == 0) {
        *out = in + i + 1;
        *outlen = 2;
        return SSL_TLSEXT_ERR_OK;
      }
      i += n + 1;
    }
    return SSL_TLSEXT_ERR_ALERT_FATAL;
  }

  void Run() {
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGPIPE);
    pthread_sigmask(SIG_BLOCK, &mask, nullptr);
    while (!stop_.load()) {
      pollfd p{fd_, POLLIN, 0};
      if (poll(&p, 1, 20) <= 0) continue;
      const int c = accept4(fd_, nullptr, nullptr, SOCK_CLOEXEC);
      if (c < 0) continue;
      timeval tv{};
      tv.tv_sec = 2;  // bound a stuck handshake
      setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
      setsockopt(c, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
      SSL* ssl = SSL_new(ctx_);
      SSL_set_fd(ssl, c);
      if (SSL_accept(ssl) == 1) {
        {
          const char* sni = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
          std::lock_guard<std::mutex> lock(mu_);
          last_sni_ = sni != nullptr ? sni : "";
          ++handshakes_;
        }
        cv_.notify_all();
        while (!stop_.load()) {
          pollfd q{c, POLLIN, 0};
          if (SSL_pending(ssl) == 0 && poll(&q, 1, 20) <= 0) continue;
          char buf[4096];
          if (SSL_read(ssl, buf, sizeof(buf)) <= 0) break;
        }
      }
      ERR_clear_error();
      SSL_free(ssl);
      close(c);
    }
  }

  SSL_CTX* ctx_ = nullptr;
  int fd_ = -1;
  ResolvedAddress addr_;
  std::atomic<bool> stop_{false};
  std::mutex mu_;
  std::condition_variable cv_;
  std::string last_sni_;  // guarded by mu_
  int handshakes_ = 0;    // guarded by mu_
  std::thread thread_;
};

// Drives the connect + handshake to completion (kOk) or failure (kError),
// bounded by a 5 s safety cap.
TlsSocket::IoStatus DriveConnect(TlsSocket& s) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  TlsSocket::IoStatus st = TlsSocket::IoStatus::kWantWrite;
  while (std::chrono::steady_clock::now() < deadline) {
    st = PollAndContinue(s);
    if (st != TlsSocket::IoStatus::kWantRead && st != TlsSocket::IoStatus::kWantWrite) break;
  }
  return st;
}

// Verification on, trusting only the server's own (self-signed) certificate.
TlsConfig TrustOnly(const Identity& id, const std::string& name_override = "") {
  TlsConfig c = CaBundleConfig(id.cert_pem);
  c.server_name_override = name_override;
  return c;
}

}  // namespace

TEST_SUITE("tls_socket") {
  TEST_CASE("in-memory mTLS identity loads and the connect starts") {
    SilentListener listener;
    const Identity id = MakeIdentity("egrpc-unit-client");
    TlsConfig config = InsecureConfig();
    config.client_cert_chain_pem = id.cert_pem;
    config.client_key_pem = id.key_pem;
    TlsSocket sock;
    CHECK(sock.StartConnect("localhost", {listener.address()}, config));
    CHECK(Connecting(sock));
    CHECK(sock.error().empty());
  }

  TEST_CASE("in-memory mTLS chain with an intermediate loads") {
    SilentListener listener;
    const Identity leaf = MakeIdentity("egrpc-unit-client");
    const Identity intermediate = MakeIdentity("egrpc-unit-intermediate");
    TlsConfig config = InsecureConfig();
    config.client_cert_chain_pem = leaf.cert_pem + intermediate.cert_pem;
    config.client_key_pem = leaf.key_pem;
    TlsSocket sock;
    CHECK(sock.StartConnect("localhost", {listener.address()}, config));
    CHECK(Connecting(sock));
  }

  TEST_CASE("in-memory mTLS requires both certificate and key") {
    SilentListener listener;
    const Identity id = MakeIdentity("egrpc-unit-client");
    {
      TlsConfig config = InsecureConfig();
      config.client_cert_chain_pem = id.cert_pem;
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
      CHECK(sock.state() == TlsSocket::State::kFailed);
      CHECK(Contains(sock.error(), "both client_cert_chain_pem and client_key_pem"));
    }
    {
      TlsConfig config = InsecureConfig();
      config.client_key_pem = id.key_pem;
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
      CHECK(Contains(sock.error(), "both client_cert_chain_pem and client_key_pem"));
    }
  }

  TEST_CASE("in-memory and path mTLS identities are mutually exclusive") {
    SilentListener listener;
    const Identity id = MakeIdentity("egrpc-unit-client");
    TlsConfig config = InsecureConfig();
    config.client_cert_chain_pem = id.cert_pem;
    config.client_key_pem = id.key_pem;
    config.client_cert_path = "/nonexistent/cert.pem";
    config.client_key_path = "/nonexistent/key.pem";
    TlsSocket sock;
    CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
    CHECK(Contains(sock.error(), "not both"));

    // Even half of the path variant conflicts.
    TlsConfig half = InsecureConfig();
    half.client_cert_chain_pem = id.cert_pem;
    half.client_key_pem = id.key_pem;
    half.client_key_path = "/nonexistent/key.pem";
    TlsSocket sock2;
    CHECK_FALSE(sock2.StartConnect("localhost", {listener.address()}, half));
    CHECK(Contains(sock2.error(), "not both"));
  }

  TEST_CASE("in-memory mTLS rejects malformed PEM") {
    SilentListener listener;
    const Identity id = MakeIdentity("egrpc-unit-client");
    SUBCASE("certificate is not PEM") {
      TlsConfig config = InsecureConfig();
      config.client_cert_chain_pem = "not a certificate";
      config.client_key_pem = id.key_pem;
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
      CHECK(Contains(sock.error(), "contained no certificate"));
    }
    SUBCASE("garbage chain certificate after the leaf") {
      TlsConfig config = InsecureConfig();
      config.client_cert_chain_pem =
          id.cert_pem + "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
      config.client_key_pem = id.key_pem;
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
      CHECK(Contains(sock.error(), "malformed certificate"));
    }
    SUBCASE("key is not PEM") {
      TlsConfig config = InsecureConfig();
      config.client_cert_chain_pem = id.cert_pem;
      config.client_key_pem = "not a key";
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
      CHECK(Contains(sock.error(), "failed to parse client key PEM"));
    }
    SUBCASE("encrypted key fails without prompting") {
      const Identity enc = MakeIdentity("egrpc-unit-client", "secret");
      TlsConfig config = InsecureConfig();
      config.client_cert_chain_pem = enc.cert_pem;
      config.client_key_pem = enc.key_pem;
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
      CHECK(Contains(sock.error(), "failed to parse client key PEM"));
    }
  }

  TEST_CASE("in-memory mTLS rejects a key that does not match the certificate") {
    SilentListener listener;
    const Identity a = MakeIdentity("egrpc-unit-a");
    const Identity b = MakeIdentity("egrpc-unit-b");
    TlsConfig config = InsecureConfig();
    config.client_cert_chain_pem = a.cert_pem;
    config.client_key_pem = b.key_pem;
    TlsSocket sock;
    CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, config));
    CHECK(sock.state() == TlsSocket::State::kFailed);
    CHECK_FALSE(sock.error().empty());
  }

  TEST_CASE("address_count and remaining_addresses track fallback progress") {
    SilentListener first;
    SilentListener second;
    TlsSocket sock;
    CHECK(sock.address_count() == 0u);
    CHECK(sock.remaining_addresses() == 0u);
    REQUIRE(sock.StartConnect("localhost", {first.address(), second.address()}, InsecureConfig()));
    CHECK(sock.address_count() == 2u);
    CHECK(sock.remaining_addresses() == 1u);
    sock.Close();
    CHECK(sock.address_count() == 0u);
    CHECK(sock.remaining_addresses() == 0u);
  }

  TEST_CASE("SkipToNextAddress moves to the next address, then fails with the reason") {
    SilentListener first;
    SilentListener second;
    TlsSocket sock;
    REQUIRE(sock.StartConnect("localhost", {first.address(), second.address()}, InsecureConfig()));
    // Drive the first attempt into the handshake: the listener never answers.
    TlsSocket::IoStatus st = PollAndContinue(sock);
    CHECK((st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite));
    REQUIRE(Connecting(sock));
    const int first_fd = sock.fd();
    CHECK(first_fd >= 0);

    st = sock.SkipToNextAddress("per-address connect timeout (first)");
    CHECK((st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite));
    CHECK(Connecting(sock));
    CHECK(sock.fd() >= 0);
    CHECK(sock.remaining_addresses() == 0u);
    CHECK(sock.address_count() == 2u);
    CHECK(sock.error().empty());
    st = PollAndContinue(sock);  // the second attempt progresses normally
    CHECK((st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite));
    CHECK(Connecting(sock));

    st = sock.SkipToNextAddress("per-address connect timeout (second)");
    CHECK(st == TlsSocket::IoStatus::kError);
    CHECK(sock.state() == TlsSocket::State::kFailed);
    CHECK(sock.fd() == -1);
    CHECK(sock.error() == "per-address connect timeout (second)");
    CHECK(sock.remaining_addresses() == 0u);
  }

  TEST_CASE("SkipToNextAddress outside the connecting phases is rejected") {
    TlsSocket idle;
    CHECK(idle.SkipToNextAddress("nope") == TlsSocket::IoStatus::kError);
    CHECK(idle.state() == TlsSocket::State::kIdle);

    SilentListener listener;
    TlsSocket closed;
    REQUIRE(closed.StartConnect("localhost", {listener.address()}, InsecureConfig()));
    closed.Close();
    CHECK(closed.SkipToNextAddress("nope") == TlsSocket::IoStatus::kError);
    CHECK(closed.state() == TlsSocket::State::kClosed);
  }

  TEST_CASE("server_name_override does not break connect start for IP-literal hosts") {
    SilentListener listener;
    TlsConfig config;  // verification on, system trust store
    config.server_name_override = "foo.test.example";
    TlsSocket sock;
    REQUIRE(sock.StartConnect("127.0.0.1", {listener.address()}, config));
    const TlsSocket::IoStatus st = PollAndContinue(sock);
    CHECK((st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite));
    CHECK(Connecting(sock));
  }

  TEST_CASE("in-memory CA bundle: valid certificates load") {
    SilentListener listener;
    const Identity a = MakeIdentity("egrpc-unit-ca-a");
    const Identity b = MakeIdentity("egrpc-unit-ca-b");
    SUBCASE("one certificate") {
      TlsSocket sock;
      CHECK(sock.StartConnect("localhost", {listener.address()}, CaBundleConfig(a.cert_pem)));
      CHECK(Connecting(sock));
      CHECK(sock.error().empty());
    }
    SUBCASE("two certificates") {
      TlsSocket sock;
      CHECK(sock.StartConnect("localhost", {listener.address()},
                              CaBundleConfig(a.cert_pem + b.cert_pem)));
      CHECK(Connecting(sock));
    }
    SUBCASE("non-PEM text around the certificates is ignored") {
      TlsSocket sock;
      CHECK(sock.StartConnect("localhost", {listener.address()},
                              CaBundleConfig("# bundle header\n" + a.cert_pem + "\n# trailer\n")));
      CHECK(Connecting(sock));
    }
  }

  TEST_CASE("in-memory CA bundle: a malformed certificate after a valid one is rejected") {
    SilentListener listener;
    const Identity a = MakeIdentity("egrpc-unit-ca-a");
    const Identity b = MakeIdentity("egrpc-unit-ca-b");
    const std::string bundles[] = {
        a.cert_pem + kGarbageCert,
        a.cert_pem + kGarbageCert + b.cert_pem,
        std::string(kGarbageCert) + a.cert_pem,
        // Truncated: BEGIN line without a matching END.
        a.cert_pem + "-----BEGIN CERTIFICATE-----\nMIIB\n",
    };
    for (const std::string& bundle : bundles) {
      CAPTURE(bundle.size());
      TlsSocket sock;
      CHECK_FALSE(sock.StartConnect("localhost", {listener.address()}, CaBundleConfig(bundle)));
      CHECK(sock.state() == TlsSocket::State::kFailed);
      CHECK(Contains(sock.error(), "malformed certificate in CA bundle PEM"));
    }
  }

  TEST_CASE("in-memory CA bundle without any certificate is rejected") {
    SilentListener listener;
    TlsSocket sock;
    CHECK_FALSE(
        sock.StartConnect("localhost", {listener.address()}, CaBundleConfig("no certs here\n")));
    CHECK(sock.state() == TlsSocket::State::kFailed);
    CHECK(Contains(sock.error(), "contained no certificates"));
  }

  TEST_CASE("malformed CA bundle fails the channel's connect with the detail") {
    SilentListener listener;
    const Identity a = MakeIdentity("egrpc-unit-ca-a");
    egrpc::internal::ChannelOptions options;
    options.connect_timeout = std::chrono::milliseconds(2000);
    egrpc::internal::ChannelImpl channel("127.0.0.1", PortOf(listener.address()),
                                         CaBundleConfig(a.cert_pem + kGarbageCert), options);
    const auto r = channel.UnaryCall("/pkg.Svc/M", "req", {},
                                     std::chrono::steady_clock::now() + std::chrono::seconds(5));
    CHECK(r.code == egrpc::internal::StatusCode::kUnavailable);
    CHECK(Contains(r.message, "malformed certificate in CA bundle PEM"));
  }

  TEST_CASE("AuthorityHost strips the port and IPv6 brackets") {
    CHECK(AuthorityHost("h") == "h");
    CHECK(AuthorityHost("h:1") == "h");
    CHECK(AuthorityHost("api.example.com:8443") == "api.example.com");
    CHECK(AuthorityHost("[::1]:1") == "::1");
    CHECK(AuthorityHost("[::1]") == "::1");
    CHECK(AuthorityHost("[fe80::1%eth0]:443") == "fe80::1%eth0");
    // A bare IPv6 literal (several colons) is a host, not host:port.
    CHECK(AuthorityHost("::1") == "::1");
    CHECK(AuthorityHost("2001:db8::1") == "2001:db8::1");
    CHECK(AuthorityHost("127.0.0.1:50051") == "127.0.0.1");
    CHECK(AuthorityHost("h:") == "h");
    CHECK(AuthorityHost("") == "");
    // Malformed bracket forms (upstream SplitHostPort rejects them): empty.
    CHECK(AuthorityHost("[::1").empty());
    CHECK(AuthorityHost("[localhost]:443").empty());
    CHECK(AuthorityHost("[localhost]").empty());
    CHECK(AuthorityHost("[::1]garbage").empty());
  }

  // --- Certificate name checks (upstream tsi_ssl_peer_matches_name) --------

  TEST_CASE("name check: CN is ignored when the certificate has any subjectAltName") {
    // CN=localhost, but the only SAN is IP:127.0.0.1.
    const Identity id = MakeServerIdentity("localhost", "IP:127.0.0.1");
    LoopbackTlsServer server(id);
    SUBCASE("handshake to \"localhost\" fails with a hostname mismatch") {
      TlsSocket sock;
      REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(sock.state() == TlsSocket::State::kFailed);
      CHECK(Contains(sock.error(), "certificate verification failed: hostname mismatch"));
      CHECK(Contains(sock.error(), "'localhost'"));
    }
    SUBCASE("SSL target name override \"localhost\" fails the same way") {
      TlsSocket sock;
      REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id, "localhost")));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(Contains(sock.error(), "hostname mismatch"));
    }
    SUBCASE("the IP SAN verifies; the CN does not cover a per-call host") {
      TlsSocket sock;
      REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id)));
      REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
      CHECK(sock.state() == TlsSocket::State::kConnected);
      CHECK(sock.PeerMatchesHost("127.0.0.1"));
      CHECK_FALSE(sock.PeerMatchesHost("localhost"));
      CHECK_FALSE(sock.PeerMatchesHost("127.0.0.2"));
    }
  }

  TEST_CASE("name check: CN is used when the certificate has no subjectAltName") {
    const Identity id = MakeServerIdentity("localhost", nullptr);
    LoopbackTlsServer server(id);
    {
      TlsSocket sock;
      REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
      REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
      CHECK(sock.error().empty());
      CHECK(sock.PeerMatchesHost("localhost"));
      CHECK_FALSE(sock.PeerMatchesHost("other.example"));
      // An IP literal never matches a CN.
      CHECK_FALSE(sock.PeerMatchesHost("127.0.0.1"));
    }
    {
      // A CN that does not match the name still fails.
      TlsSocket sock;
      REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id, "other.example")));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(Contains(sock.error(), "certificate verification failed"));
    }
  }

  TEST_CASE("name check: any subjectAltName entry makes the CN irrelevant") {
    // Upstream counts every SAN entry (other types included) toward
    // disabling the CN fallback.
    SUBCASE("otherName-only SAN: the CN is ignored") {
      const Identity id = MakeServerIdentity("localhost", "otherName:1.2.3.4;UTF8:egrpc-test");
      LoopbackTlsServer server(id);
      TlsSocket sock;
      REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(Contains(sock.error(), "certificate verification failed: hostname mismatch"));
    }
    SUBCASE("URI-only SAN: the CN is ignored") {
      const Identity id = MakeServerIdentity("localhost", "URI:spiffe://test.example/svc");
      LoopbackTlsServer server(id);
      TlsSocket sock;
      REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(Contains(sock.error(), "hostname mismatch"));
    }
    SUBCASE("email-only SAN: the CN is ignored") {
      const Identity id = MakeServerIdentity("localhost", "email:ops@test.example");
      LoopbackTlsServer server(id);
      TlsSocket sock;
      REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(Contains(sock.error(), "hostname mismatch"));
    }
  }

  TEST_CASE("name check: DNS SAN still matches when a different CN is present") {
    const Identity id = MakeServerIdentity("unrelated-cn", "DNS:localhost,IP:127.0.0.1");
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
    REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
    CHECK(sock.PeerMatchesHost("localhost"));
    CHECK(sock.PeerMatchesHost("127.0.0.1"));
    CHECK_FALSE(sock.PeerMatchesHost("unrelated-cn"));
  }

  TEST_CASE("name check: a terminal root dot names the same host") {
    // Certificates never carry the root dot: "localhost." is verified and
    // sent as SNI as "localhost", and passes the per-call host check.
    const Identity id = MakeServerIdentity("unrelated-cn", "DNS:localhost");
    SUBCASE("target host \"localhost.\"") {
      LoopbackTlsServer server(id);
      TlsSocket sock;
      REQUIRE(sock.StartConnect("localhost.", {server.address()}, TrustOnly(id)));
      REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
      CHECK(sock.error().empty());
      CHECK(sock.tls_name() == "localhost");
      CHECK(server.WaitForSni() == "localhost");
      CHECK(sock.PeerMatchesHost("localhost."));
      CHECK(sock.PeerMatchesHost("localhost"));
      CHECK_FALSE(sock.PeerMatchesHost("other.example."));
    }
    SUBCASE("SSL target name override \"localhost.\"") {
      LoopbackTlsServer server(id);
      TlsSocket sock;
      REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id, "localhost.")));
      REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
      CHECK(sock.tls_name() == "localhost");
      CHECK(server.WaitForSni() == "localhost");
    }
    SUBCASE("control: the dot does not make a different name match") {
      LoopbackTlsServer server(id);
      TlsSocket sock;
      REQUIRE(sock.StartConnect("other.example.", {server.address()}, TrustOnly(id)));
      CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
      CHECK(Contains(sock.error(), "hostname mismatch"));
    }
  }

  TEST_CASE("name check: partial wildcard SAN never matches, full wildcard does") {
    SUBCASE("f*.test.example does not cover foo.test.example") {
      const Identity id = MakeServerIdentity("partial", "DNS:f*.test.example,IP:127.0.0.1");
      LoopbackTlsServer server(id);
      {
        TlsSocket sock;
        REQUIRE(
            sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id, "foo.test.example")));
        CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
        CHECK(Contains(sock.error(), "certificate verification failed"));
      }
      {
        TlsSocket sock;
        REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id)));
        REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
        CHECK_FALSE(sock.PeerMatchesHost("foo.test.example"));
        CHECK_FALSE(sock.PeerMatchesHost("f.test.example"));
      }
    }
    SUBCASE("control: *.test.example covers foo.test.example") {
      const Identity id = MakeServerIdentity("full", "DNS:*.test.example,IP:127.0.0.1");
      LoopbackTlsServer server(id);
      {
        TlsSocket sock;
        REQUIRE(
            sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id, "foo.test.example")));
        CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
      }
      {
        TlsSocket sock;
        REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id)));
        REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
        CHECK(sock.PeerMatchesHost("foo.test.example"));
        CHECK_FALSE(sock.PeerMatchesHost("a.b.test.example"));
      }
    }
  }

  TEST_CASE("name check: a terminal dot on the certificate entry is dropped") {
    const Identity id = MakeServerIdentity("unrelated-cn", "DNS:localhost.,DNS:*.test.example.");
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
    REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
    CHECK(sock.error().empty());
    CHECK(sock.PeerMatchesHost("localhost"));
    CHECK(sock.PeerMatchesHost("localhost."));
    CHECK(sock.PeerMatchesHost("a.test.example"));
    CHECK_FALSE(sock.PeerMatchesHost("other.example"));
  }

  TEST_CASE("name check: matching is case-insensitive") {
    const Identity id = MakeServerIdentity("unrelated-cn", "DNS:LocalHost,DNS:*.Test.Example");
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("LOCALHOST", {server.address()}, TrustOnly(id)));
    REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
    CHECK(sock.PeerMatchesHost("localhost"));
    CHECK(sock.PeerMatchesHost("A.TEST.example"));
    CHECK_FALSE(sock.PeerMatchesHost("localhostx"));
  }

  TEST_CASE("name check: wildcard rules follow upstream") {
    const Identity id =
        MakeServerIdentity("unrelated-cn", "IP:127.0.0.1,DNS:*.test.example,DNS:*,DNS:*.com");
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id)));
    REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
    // "*." covers exactly one whole left-most label.
    CHECK(sock.PeerMatchesHost("a.test.example"));
    CHECK_FALSE(sock.PeerMatchesHost("a.b.test.example"));
    CHECK_FALSE(sock.PeerMatchesHost("test.example"));
    // A bare "*" and a wildcard over a single label ("*.com") never match.
    CHECK_FALSE(sock.PeerMatchesHost("localhost"));
    CHECK_FALSE(sock.PeerMatchesHost("example.com"));
    CHECK_FALSE(sock.PeerMatchesHost("com"));
  }

  TEST_CASE("name check: IP names match SAN entries exactly") {
    const Identity id = MakeServerIdentity("127.0.0.3", "IP:127.0.0.1,IP:::1,DNS:127.0.0.2");
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id)));
    REQUIRE(DriveConnect(sock) == TlsSocket::IoStatus::kOk);
    CHECK(sock.PeerMatchesHost("::1"));
    // An IPv6 zone id is ignored.
    CHECK(sock.PeerMatchesHost("::1%eth0"));
    CHECK(sock.PeerMatchesHost("127.0.0.1%lo"));
    // As upstream, an IP name is compared exactly with the text of every SAN
    // entry (a DNS entry spelled as an IP too), but never with the CN.
    CHECK(sock.PeerMatchesHost("127.0.0.2"));
    CHECK_FALSE(sock.PeerMatchesHost("127.0.0.3"));
    CHECK_FALSE(sock.PeerMatchesHost("::2"));
    CHECK_FALSE(sock.PeerMatchesHost("127.0.0.10"));
  }

  TEST_CASE("name check: an IP mismatch fails the handshake as a hostname mismatch") {
    const Identity id = MakeServerIdentity("127.0.0.1", "IP:127.0.0.2,DNS:localhost");
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("127.0.0.1", {server.address()}, TrustOnly(id)));
    CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
    CHECK(Contains(sock.error(), "certificate verification failed: hostname mismatch"));
    CHECK(Contains(sock.error(), "'127.0.0.1'"));
    // No SNI is sent for a name that looks like an IP address.
    CHECK(server.WaitForSni().empty());
  }

  TEST_CASE("name check: an undecodable IP SAN entry rejects the certificate") {
    // Upstream fails peer construction on an IP SAN that is neither 4 nor
    // 16 bytes, so even the valid DNS:localhost entry next to it never
    // counts.
    GENERAL_NAMES* bad = LocalhostSanWithIpOfLength(5);
    const Identity id = MakeServerIdentity("localhost", nullptr, bad);
    GENERAL_NAMES_free(bad);
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
    CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
    CHECK(Contains(sock.error(), "certificate verification failed: hostname mismatch"));

    // Control: the same certificate shape with a 4-byte IP verifies.
    GENERAL_NAMES* good = LocalhostSanWithIpOfLength(4);
    const Identity ok_id = MakeServerIdentity("localhost", nullptr, good);
    GENERAL_NAMES_free(good);
    LoopbackTlsServer ok_server(ok_id);
    TlsSocket ok_sock;
    REQUIRE(ok_sock.StartConnect("localhost", {ok_server.address()}, TrustOnly(ok_id)));
    REQUIRE(DriveConnect(ok_sock) == TlsSocket::IoStatus::kOk);
    CHECK(ok_sock.PeerMatchesHost("localhost"));
    CHECK(ok_sock.PeerMatchesHost("127.0.0.1"));
  }

  TEST_CASE("name check: an undecodable CN rejects the certificate even when a SAN matches") {
    // A CN whose value is a BIT STRING cannot be converted to UTF-8; upstream
    // fails peer construction, so the matching DNS:localhost SAN never
    // counts.
    const Identity id =
        MakeServerIdentity("localhost", "DNS:localhost,IP:127.0.0.1", nullptr, V_ASN1_BIT_STRING);
    LoopbackTlsServer server(id);
    TlsSocket sock;
    REQUIRE(sock.StartConnect("localhost", {server.address()}, TrustOnly(id)));
    CHECK(DriveConnect(sock) == TlsSocket::IoStatus::kError);
    CHECK(Contains(sock.error(), "certificate verification failed: hostname mismatch"));

    // Control: the same SANs with an ordinary CN verify.
    const Identity ok_id = MakeServerIdentity("localhost", "DNS:localhost,IP:127.0.0.1");
    LoopbackTlsServer ok_server(ok_id);
    TlsSocket ok_sock;
    REQUIRE(ok_sock.StartConnect("localhost", {ok_server.address()}, TrustOnly(ok_id)));
    CHECK(DriveConnect(ok_sock) == TlsSocket::IoStatus::kOk);
  }
}  // TEST_SUITE("tls_socket")
