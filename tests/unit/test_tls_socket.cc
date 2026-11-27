// egrpc — unit tests for TlsSocket configuration and address fallback
// (design §4.1): in-memory mTLS identity loading (TlsConfig
// client_cert_chain_pem / client_key_pem) and SkipToNextAddress /
// remaining_addresses / address_count, in-memory CA bundle parsing, and
// AuthorityHost(). Loopback only: listeners accept TCP
// via the kernel backlog but never speak TLS, so handshakes stay pending.
// Suite "tls_socket".

#include <arpa/inet.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <string>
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
    // Unterminated bracket: returned unchanged.
    CHECK(AuthorityHost("[::1") == "[::1");
  }
}  // TEST_SUITE("tls_socket")
