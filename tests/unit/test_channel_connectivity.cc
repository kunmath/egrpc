// egrpc — unit tests for the grpc::Channel connectivity API
// (GetState / WaitForStateChange / WaitForConnected, incl. the immediate
// failure of a watch on a SHUTDOWN channel), the upstream extras
// (experimental::ChannelResetConnectionBackoff, GetLoadBalancingPolicyName,
// GetServiceConfigJSON), per-call ClientContext::set_authority, and received
// `-bin` metadata splitting (comma-joined values decoded element by element;
// malformed base64 fails the call with INTERNAL). Runs the real shim +
// ChannelImpl against an in-process loopback TLS (ALPN h2) server built on
// OpenSSL + an nghttp2 server session, which records each request's
// :authority / :path and answers with configurable trailers. Suite
// "channel_connectivity".

#include <arpa/inet.h>
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/impl/client_unary_call.h>
#include <grpcpp/impl/rpc_method.h>
#include <grpcpp/support/sync_stream.h>
#include <netinet/in.h>
#include <nghttp2/nghttp2.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "core/channel_impl.h"
#include "doctest/doctest.h"

namespace {

using egrpc::internal::ChannelImpl;
using egrpc::internal::ChannelOptions;
using egrpc::internal::TlsConfig;

struct SeenRequest {
  std::string authority;
  std::string path;
};

// Loopback TLS + HTTP/2 server. One connection at a time, served on a
// background thread; every request stream is answered, once the client half
// closes it, with :status 200 + application/grpc HEADERS followed by trailers
// (grpc-status + `extra_trailers`).
class FakeGrpcServer {
 public:
  explicit FakeGrpcServer(std::vector<std::pair<std::string, std::string>> extra_trailers = {},
                          std::string grpc_status = "12")
      : extra_trailers_(std::move(extra_trailers)), grpc_status_(std::move(grpc_status)) {
    MakeContext();
    listen_fd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    REQUIRE(listen_fd_ >= 0);
    const int one = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    REQUIRE(bind(listen_fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0);
    REQUIRE(listen(listen_fd_, 8) == 0);
    socklen_t len = sizeof(sa);
    REQUIRE(getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&sa), &len) == 0);
    port_ = ntohs(sa.sin_port);
    thread_ = std::thread([this] { Run(); });
  }

  ~FakeGrpcServer() {
    stop_.store(true);
    thread_.join();
    close(listen_fd_);
    SSL_CTX_free(ctx_);
  }

  FakeGrpcServer(const FakeGrpcServer&) = delete;
  FakeGrpcServer& operator=(const FakeGrpcServer&) = delete;

  uint16_t port() const { return port_; }

  std::vector<SeenRequest> requests() const {
    std::lock_guard<std::mutex> lock(mu_);
    return requests_;
  }

 private:
  struct Conn {
    FakeGrpcServer* server = nullptr;
    nghttp2_session* session = nullptr;
    std::map<int32_t, SeenRequest> streams;
  };

  static int AlpnSelect(SSL*, const unsigned char** out, unsigned char* outlen,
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

  void MakeContext() {
    EVP_PKEY* pkey = EVP_EC_gen("P-256");
    REQUIRE(pkey != nullptr);
    X509* x = X509_new();
    REQUIRE(x != nullptr);
    X509_set_version(x, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
    X509_gmtime_adj(X509_getm_notBefore(x), -60);
    X509_gmtime_adj(X509_getm_notAfter(x), 3600);
    X509_set_pubkey(x, pkey);
    X509_NAME* name = X509_get_subject_name(x);
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                               reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
    X509_set_issuer_name(x, name);
    REQUIRE(X509_sign(x, pkey, EVP_sha256()) > 0);

    ctx_ = SSL_CTX_new(TLS_server_method());
    REQUIRE(ctx_ != nullptr);
    REQUIRE(SSL_CTX_use_certificate(ctx_, x) == 1);
    REQUIRE(SSL_CTX_use_PrivateKey(ctx_, pkey) == 1);
    SSL_CTX_set_alpn_select_cb(ctx_, AlpnSelect, nullptr);
    X509_free(x);
    EVP_PKEY_free(pkey);
  }

  static int OnHeader(nghttp2_session*, const nghttp2_frame* frame, const uint8_t* name,
                      size_t namelen, const uint8_t* value, size_t valuelen, uint8_t,
                      void* user_data) {
    auto* conn = static_cast<Conn*>(user_data);
    if (frame->hd.type != NGHTTP2_HEADERS) return 0;
    const std::string n(reinterpret_cast<const char*>(name), namelen);
    const std::string v(reinterpret_cast<const char*>(value), valuelen);
    SeenRequest& req = conn->streams[frame->hd.stream_id];
    if (n == ":authority") req.authority = v;
    if (n == ":path") req.path = v;
    return 0;
  }

  static int OnFrameRecv(nghttp2_session* session, const nghttp2_frame* frame, void* user_data) {
    auto* conn = static_cast<Conn*>(user_data);
    if ((frame->hd.type != NGHTTP2_HEADERS && frame->hd.type != NGHTTP2_DATA) ||
        (frame->hd.flags & NGHTTP2_FLAG_END_STREAM) == 0) {
      return 0;
    }
    const int32_t sid = frame->hd.stream_id;
    {
      std::lock_guard<std::mutex> lock(conn->server->mu_);
      conn->server->requests_.push_back(conn->streams[sid]);
    }
    auto nv = [](const std::string& k, const std::string& v) {
      return nghttp2_nv{reinterpret_cast<uint8_t*>(const_cast<char*>(k.data())),
                        reinterpret_cast<uint8_t*>(const_cast<char*>(v.data())), k.size(), v.size(),
                        NGHTTP2_NV_FLAG_NONE};
    };
    static const std::string kStatus = ":status";
    static const std::string k200 = "200";
    static const std::string kCt = "content-type";
    static const std::string kGrpc = "application/grpc";
    static const std::string kGrpcStatus = "grpc-status";
    const nghttp2_nv head[] = {nv(kStatus, k200), nv(kCt, kGrpc)};
    nghttp2_submit_headers(session, NGHTTP2_FLAG_NONE, sid, nullptr, head, 2, nullptr);
    std::vector<nghttp2_nv> trailers;
    trailers.push_back(nv(kGrpcStatus, conn->server->grpc_status_));
    for (const auto& kv : conn->server->extra_trailers_)
      trailers.push_back(nv(kv.first, kv.second));
    nghttp2_submit_headers(session, NGHTTP2_FLAG_END_STREAM, sid, nullptr, trailers.data(),
                           trailers.size(), nullptr);
    return 0;
  }

  void Run() {
    while (!stop_.load()) {
      pollfd p{listen_fd_, POLLIN, 0};
      if (poll(&p, 1, 20) <= 0) continue;
      const int fd = accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
      if (fd < 0) continue;
      Serve(fd);
      close(fd);
    }
  }

  void Serve(int fd) {
    SSL* ssl = SSL_new(ctx_);
    SSL_set_fd(ssl, fd);
    if (SSL_accept(ssl) != 1) {
      ERR_clear_error();
      SSL_free(ssl);
      return;
    }
    Conn conn;
    conn.server = this;
    nghttp2_session_callbacks* cb = nullptr;
    nghttp2_session_callbacks_new(&cb);
    nghttp2_session_callbacks_set_on_header_callback(cb, OnHeader);
    nghttp2_session_callbacks_set_on_frame_recv_callback(cb, OnFrameRecv);
    nghttp2_session_server_new(&conn.session, cb, &conn);
    nghttp2_session_callbacks_del(cb);
    nghttp2_submit_settings(conn.session, NGHTTP2_FLAG_NONE, nullptr, 0);

    bool alive = true;
    while (alive && !stop_.load()) {
      for (;;) {
        const uint8_t* chunk = nullptr;
        const ssize_t n = nghttp2_session_mem_send(conn.session, &chunk);
        if (n <= 0) break;
        if (SSL_write(ssl, chunk, static_cast<int>(n)) <= 0) {
          alive = false;
          break;
        }
      }
      if (!alive) break;
      if (SSL_pending(ssl) == 0) {
        pollfd p{fd, POLLIN, 0};
        if (poll(&p, 1, 20) <= 0) continue;
      }
      uint8_t buf[16384];
      const int r = SSL_read(ssl, buf, sizeof(buf));
      if (r <= 0) break;  // EOF / client close
      if (nghttp2_session_mem_recv(conn.session, buf, static_cast<size_t>(r)) < 0) break;
    }
    nghttp2_session_del(conn.session);
    ERR_clear_error();
    SSL_free(ssl);
  }

  const std::vector<std::pair<std::string, std::string>> extra_trailers_;
  const std::string grpc_status_;
  SSL_CTX* ctx_ = nullptr;
  int listen_fd_ = -1;
  uint16_t port_ = 0;
  std::atomic<bool> stop_{false};
  std::thread thread_;
  mutable std::mutex mu_;
  std::vector<SeenRequest> requests_;
};

std::shared_ptr<grpc::Channel> MakeChannel(const std::string& host, uint16_t port) {
  TlsConfig tls;
  tls.insecure_skip_verify_for_testing_only = true;
  ChannelOptions options;
  options.connect_timeout = std::chrono::milliseconds(2000);
  return grpc::Channel::FromImpl(std::make_unique<ChannelImpl>(host, port, tls, options));
}

std::chrono::system_clock::time_point In(int ms) {
  return std::chrono::system_clock::now() + std::chrono::milliseconds(ms);
}

grpc::Status Unary(grpc::Channel* channel, grpc::ClientContext* ctx) {
  static const grpc::internal::RpcMethod kMethod("/pkg.Svc/Unary",
                                                 grpc::internal::RpcMethod::NORMAL_RPC);
  ctx->set_deadline(In(5000));
  std::string response;
  return grpc::internal::BlockingUnaryCallRaw(channel, kMethod, ctx, std::string(), &response);
}

std::vector<std::string> Values(const std::multimap<grpc::string_ref, grpc::string_ref>& md,
                                const char* key) {
  std::vector<std::string> out;
  auto range = md.equal_range(grpc::string_ref(key));
  for (auto it = range.first; it != range.second; ++it) {
    out.emplace_back(it->second.data(), it->second.size());
  }
  return out;
}

// Runs `drive` (which completes a call on `ctx`) on one thread while this
// thread reads ctx.peer() in a tight loop until it is done. TSan regression:
// peer() and the call driver's publication must be synchronized. Returns the
// final peer().
std::string PeerWhileCallCompletes(grpc::ClientContext* ctx, const std::function<void()>& drive) {
  std::atomic<bool> start{false};
  std::atomic<bool> done{false};
  std::thread caller([&] {
    while (!start.load(std::memory_order_acquire)) {
    }
    drive();
    done.store(true, std::memory_order_release);
  });
  start.store(true, std::memory_order_release);
  size_t reads = 0;
  while (!done.load(std::memory_order_acquire)) {
    reads += ctx->peer().size() + 1;
  }
  caller.join();
  CHECK(reads > 0);
  return ctx->peer();
}

}  // namespace

TEST_SUITE("channel_connectivity") {
  TEST_CASE("ToSteadyDeadline saturates max and clamps past deadlines") {
    using grpc::internal::ToSteadyDeadline;
    CHECK(ToSteadyDeadline(std::chrono::system_clock::time_point::max()) ==
          std::chrono::steady_clock::time_point::max());
    CHECK(ToSteadyDeadline(std::chrono::steady_clock::time_point::max()) ==
          std::chrono::steady_clock::time_point::max());
    const auto before = std::chrono::steady_clock::now();
    const auto past = ToSteadyDeadline(std::chrono::system_clock::now() - std::chrono::hours(1));
    const auto after = std::chrono::steady_clock::now();
    CHECK(past >= before);
    CHECK(past <= after);
    const auto ancient = ToSteadyDeadline(
        std::chrono::time_point<std::chrono::system_clock, std::chrono::hours>::min());
    CHECK(ancient <= std::chrono::steady_clock::now());
    CHECK(ancient >= before);
    const auto later =
        ToSteadyDeadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    CHECK(later > before + std::chrono::seconds(9));
    CHECK(later < std::chrono::steady_clock::now() + std::chrono::seconds(11));
    // Huge but finite: no overflow, saturates.
    const auto far = std::chrono::time_point<std::chrono::system_clock, std::chrono::hours>::max() -
                     std::chrono::hours(1);
    CHECK(ToSteadyDeadline(far) == std::chrono::steady_clock::time_point::max());
  }

  TEST_CASE("lame channel: TRANSIENT_FAILURE forever, waits time out") {
    auto channel = grpc::Channel::Lame(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "lame"));
    CHECK(channel->GetState(false) == GRPC_CHANNEL_TRANSIENT_FAILURE);
    CHECK(channel->GetState(true) == GRPC_CHANNEL_TRANSIENT_FAILURE);
    const auto start = std::chrono::steady_clock::now();
    CHECK_FALSE(channel->WaitForStateChange(GRPC_CHANNEL_TRANSIENT_FAILURE, In(100)));
    CHECK(std::chrono::steady_clock::now() - start >= std::chrono::milliseconds(90));
    // A different last_observed is an immediate "changed".
    CHECK(channel->WaitForStateChange(GRPC_CHANNEL_IDLE, In(5000)));
    CHECK_FALSE(channel->WaitForConnected(In(50)));
  }

  TEST_CASE("unreachable target: IDLE until asked, WaitForConnected times out") {
    // Port 1 on loopback: connection refused on every attempt.
    auto channel = MakeChannel("127.0.0.1", 1);
    CHECK(channel->GetState(false) == GRPC_CHANNEL_IDLE);
    // An expired deadline returns immediately without connecting.
    CHECK_FALSE(channel->WaitForStateChange(GRPC_CHANNEL_IDLE, In(-10)));
    CHECK(channel->GetState(false) == GRPC_CHANNEL_IDLE);

    const auto start = std::chrono::steady_clock::now();
    CHECK_FALSE(channel->WaitForConnected(In(300)));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    CHECK(elapsed >= std::chrono::milliseconds(250));
    CHECK(elapsed < std::chrono::seconds(3));
    const auto state = channel->GetState(false);
    CHECK((state == GRPC_CHANNEL_CONNECTING || state == GRPC_CHANNEL_TRANSIENT_FAILURE));
  }

  TEST_CASE("GetState(true) on IDLE starts connecting; steady_clock deadlines accepted") {
    auto channel = MakeChannel("127.0.0.1", 1);
    CHECK(channel->GetState(true) == GRPC_CHANNEL_IDLE);
    CHECK(channel->WaitForStateChange(GRPC_CHANNEL_IDLE,
                                      std::chrono::steady_clock::now() + std::chrono::seconds(5)));
    CHECK(channel->GetState(false) != GRPC_CHANNEL_IDLE);
  }

  TEST_CASE("reachable target: WaitForConnected reaches READY") {
    FakeGrpcServer server;
    auto channel = MakeChannel("127.0.0.1", server.port());
    CHECK(channel->GetState(false) == GRPC_CHANNEL_IDLE);
    REQUIRE(channel->WaitForConnected(In(5000)));
    CHECK(channel->GetState(false) == GRPC_CHANNEL_READY);
    // Already READY: returns true without waiting.
    CHECK(channel->WaitForConnected(In(0)));
  }

  TEST_CASE("ClientContext::set_authority overrides :authority per call") {
    FakeGrpcServer server;
    auto channel = MakeChannel("127.0.0.1", server.port());
    const std::string default_authority = "127.0.0.1:" + std::to_string(server.port());

    {
      grpc::ClientContext ctx;
      CHECK(Unary(channel.get(), &ctx).error_code() == grpc::StatusCode::UNIMPLEMENTED);
    }
    {
      grpc::ClientContext ctx;
      ctx.set_authority("override.example.com:8443");
      CHECK(Unary(channel.get(), &ctx).error_code() == grpc::StatusCode::UNIMPLEMENTED);
    }
    {
      static const grpc::internal::RpcMethod kStream("/pkg.Svc/Stream",
                                                     grpc::internal::RpcMethod::SERVER_STREAMING);
      grpc::ClientContext ctx;
      ctx.set_deadline(In(5000));
      ctx.set_authority("stream.example.com");
      auto reader =
          grpc::internal::StartServerStreamRaw(channel.get(), kStream, &ctx, std::string());
      std::string msg;
      CHECK_FALSE(reader->ReadRaw(&msg));
      CHECK(reader->Finish().error_code() == grpc::StatusCode::UNIMPLEMENTED);
    }
    {
      grpc::ClientContext ctx;  // the override does not stick to the channel
      CHECK(Unary(channel.get(), &ctx).error_code() == grpc::StatusCode::UNIMPLEMENTED);
    }

    const auto seen = server.requests();
    REQUIRE(seen.size() == 4);
    CHECK(seen[0].authority == default_authority);
    CHECK(seen[0].path == "/pkg.Svc/Unary");
    CHECK(seen[1].authority == "override.example.com:8443");
    CHECK(seen[2].authority == "stream.example.com");
    CHECK(seen[2].path == "/pkg.Svc/Stream");
    CHECK(seen[3].authority == default_authority);
  }

  TEST_CASE("comma-joined -bin metadata is split and decoded element by element") {
    FakeGrpcServer server({
        {"x-multi-bin", "AAE, AAI=,\tAAM"},
        {"x-single-bin", "AAE="},
        {"x-text", "a, b"},
    });
    auto channel = MakeChannel("127.0.0.1", server.port());
    grpc::ClientContext ctx;
    CHECK(Unary(channel.get(), &ctx).error_code() == grpc::StatusCode::UNIMPLEMENTED);

    const auto& md = ctx.GetServerTrailingMetadata();
    const std::vector<std::string> multi = Values(md, "x-multi-bin");
    REQUIRE(multi.size() == 3);
    CHECK(multi[0] == std::string("\x00\x01", 2));
    CHECK(multi[1] == std::string("\x00\x02", 2));
    CHECK(multi[2] == std::string("\x00\x03", 2));
    CHECK(Values(md, "x-single-bin") == std::vector<std::string>{std::string("\x00\x01", 2)});
    // Non-bin values are never split.
    CHECK(Values(md, "x-text") == std::vector<std::string>{"a, b"});
  }

  TEST_CASE("malformed base64 in received -bin metadata fails the call with INTERNAL") {
    // Upstream rejects an illegal base64 -bin value as a stream error, even
    // when only one comma-joined element is bad.
    for (const char* bad : {"AAE,!!", "!!", "AAE=AAE="}) {
      CAPTURE(bad);
      FakeGrpcServer server({{"x-bad-bin", bad}});
      auto channel = MakeChannel("127.0.0.1", server.port());
      grpc::ClientContext ctx;
      const grpc::Status s = Unary(channel.get(), &ctx);
      CHECK(s.error_code() == grpc::StatusCode::INTERNAL);
      CHECK(ctx.egrpc_status_is_local());
      CHECK(Values(ctx.GetServerTrailingMetadata(), "x-bad-bin").empty());
    }
  }

  TEST_CASE("out-of-range wire grpc-status surfaces unchanged through the shim") {
    // grpc::StatusCode has a fixed `int` underlying type, so a code > 16
    // from the wire is representable (no UB on the cast; UBSan-clean).
    for (const char* wire : {"17", "99", "2147483647"}) {
      CAPTURE(wire);
      FakeGrpcServer server({}, wire);
      auto channel = MakeChannel("127.0.0.1", server.port());
      grpc::ClientContext ctx;
      const grpc::Status s = Unary(channel.get(), &ctx);
      CHECK(static_cast<int>(s.error_code()) == std::stoi(wire));
      CHECK_FALSE(s.ok());
      CHECK_FALSE(ctx.egrpc_status_is_local());
    }
  }

  TEST_CASE("watching a SHUTDOWN channel fails at once; WaitForConnected returns false") {
    auto owned = std::make_unique<ChannelImpl>("127.0.0.1", 1, TlsConfig{}, ChannelOptions{});
    ChannelImpl* impl = owned.get();  // valid while `channel` lives
    std::shared_ptr<grpc::Channel> channel = grpc::Channel::FromImpl(std::move(owned));
    impl->Shutdown();
    REQUIRE(channel->GetState(false) == GRPC_CHANNEL_SHUTDOWN);
    CHECK(channel->GetState(true) == GRPC_CHANNEL_SHUTDOWN);

    const auto start = std::chrono::steady_clock::now();
    CHECK_FALSE(channel->WaitForStateChange(GRPC_CHANNEL_SHUTDOWN, In(5000)));
    CHECK_FALSE(channel->WaitForConnected(In(5000)));
    CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(1));
    // A different last_observed is still an immediate "changed".
    CHECK(channel->WaitForStateChange(GRPC_CHANNEL_READY, In(5000)));
  }

  TEST_CASE("ChannelResetConnectionBackoff: no-op on lame and null channels") {
    auto lame = grpc::Channel::Lame(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "lame"));
    grpc::experimental::ChannelResetConnectionBackoff(lame.get());
    grpc::experimental::ChannelResetConnectionBackoff(nullptr);
    CHECK(lame->GetState(false) == GRPC_CHANNEL_TRANSIENT_FAILURE);
  }

  TEST_CASE("ChannelResetConnectionBackoff skips a pending reconnect backoff") {
    // Port 1 on loopback refuses at once; a 60 s backoff would hold off the
    // second attempt far past this test's timeout.
    ChannelOptions options;
    options.initial_reconnect_backoff = std::chrono::seconds(60);
    options.max_reconnect_backoff = std::chrono::seconds(60);
    options.reconnect_backoff_jitter = 0.0;
    auto owned = std::make_unique<ChannelImpl>("127.0.0.1", 1, TlsConfig{}, options);
    ChannelImpl* impl = owned.get();
    std::shared_ptr<grpc::Channel> channel = grpc::Channel::FromImpl(std::move(owned));

    channel->GetState(true);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (channel->GetState(false) != GRPC_CHANNEL_TRANSIENT_FAILURE &&
           std::chrono::steady_clock::now() < deadline) {
      channel->WaitForStateChange(channel->GetState(false), deadline);
    }
    REQUIRE(channel->GetState(false) == GRPC_CHANNEL_TRANSIENT_FAILURE);
    REQUIRE(impl->connect_attempts() == 1u);

    grpc::experimental::ChannelResetConnectionBackoff(channel.get());
    while (impl->connect_attempts() < 2u && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    CHECK(impl->connect_attempts() >= 2u);
  }

  TEST_CASE("GetLoadBalancingPolicyName / GetServiceConfigJSON") {
    auto lame = grpc::Channel::Lame(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "lame"));
    CHECK(lame->GetLoadBalancingPolicyName() == "pick_first");
    CHECK(lame->GetServiceConfigJSON().empty());
    auto live = MakeChannel("127.0.0.1", 1);
    const grpc::Channel& const_live = *live;
    CHECK(const_live.GetLoadBalancingPolicyName() == "pick_first");
    CHECK(const_live.GetServiceConfigJSON().empty());
  }

  TEST_CASE("ClientContext::peer() is safe to read while the call completes") {
    static const grpc::internal::RpcMethod kStream("/pkg.Svc/Stream",
                                                   grpc::internal::RpcMethod::SERVER_STREAMING);
    FakeGrpcServer server;
    auto channel = MakeChannel("127.0.0.1", server.port());
    const std::string want = "ipv4:127.0.0.1:" + std::to_string(server.port());
    for (int i = 0; i < 5; ++i) {
      CAPTURE(i);
      {
        // Server streaming: one thread drains and Finish()es.
        grpc::ClientContext ctx;
        ctx.set_deadline(In(5000));
        auto reader = grpc::internal::StartServerStreamRaw(channel.get(), kStream, &ctx, "");
        REQUIRE(reader != nullptr);
        grpc::Status status;
        const std::string peer = PeerWhileCallCompletes(&ctx, [&] {
          std::string response;
          while (reader->ReadRaw(&response)) {
          }
          status = reader->Finish();
        });
        CHECK(status.error_code() == grpc::StatusCode::UNIMPLEMENTED);  // server's grpc-status 12
        CHECK(peer == want);
      }
      {
        // Unary: the blocking call runs on the other thread.
        grpc::ClientContext ctx;
        grpc::Status status;
        const std::string peer =
            PeerWhileCallCompletes(&ctx, [&] { status = Unary(channel.get(), &ctx); });
        CHECK(status.error_code() == grpc::StatusCode::UNIMPLEMENTED);
        CHECK(peer == want);
      }
    }
  }

  TEST_CASE("ClientContext::peer() is safe to read while a never-connected call completes") {
    // Reference reproducer: nothing listens, the stream fails UNAVAILABLE and
    // peer() falls back to the channel target.
    static const grpc::internal::RpcMethod kStream("/pkg.Svc/Stream",
                                                   grpc::internal::RpcMethod::SERVER_STREAMING);
    auto channel = MakeChannel("127.0.0.1", 1);
    for (int i = 0; i < 3; ++i) {
      CAPTURE(i);
      grpc::ClientContext ctx;
      ctx.set_deadline(In(2000));
      auto reader = grpc::internal::StartServerStreamRaw(channel.get(), kStream, &ctx, "");
      REQUIRE(reader != nullptr);
      grpc::Status status;
      const std::string peer = PeerWhileCallCompletes(&ctx, [&] {
        std::string response;
        while (reader->ReadRaw(&response)) {
        }
        status = reader->Finish();
      });
      CHECK(status.error_code() == grpc::StatusCode::UNAVAILABLE);
      CHECK(peer == "127.0.0.1:1");
    }
  }
}
