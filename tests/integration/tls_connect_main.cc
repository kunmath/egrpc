// egrpc — M1 acceptance probe (design §8, M1).
//
// Connects to host:port over TLS using EventThread + TlsSocket exactly the
// way ChannelImpl will: the caller thread posts a connect op, the EventThread
// drives the non-blocking connect + handshake off poll(), and a timer bounds
// the attempt. Prints one line and exits:
//   CONNECTED alpn=h2          → exit 0
//   FAILED: <detail>           → exit 1
//   USAGE error                → exit 2
//
// Driven by tests/test_tls.py against Python TLS servers (ALPN h2,
// http/1.1-only, untrusted cert).

#include <poll.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <string>

#include "core/event_thread.h"
#include "transport/dns_resolver.h"
#include "transport/tls_socket.h"

namespace {

struct ProbeArgs {
  std::string host;
  uint16_t port = 0;
  egrpc::internal::TlsConfig tls;
  int timeout_ms = 10000;
  bool resume_check = false;
  bool resume_reject_check = false;
  std::string reject_server_name;
};

int Usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s --host H --port P [--ca FILE] [--client-cert FILE --client-key FILE]\n"
               "          [--insecure] [--timeout-ms N] [--resume-check]\n"
               "          [--resume-reject-check] [--reject-server-name NAME]\n",
               argv0);
  return 2;
}

}  // namespace

int main(int argc, char** argv) {
  ProbeArgs args;
  for (int i = 1; i < argc; ++i) {
    const std::string flag = argv[i];
    auto next = [&]() -> const char* { return (i + 1 < argc) ? argv[++i] : nullptr; };
    if (flag == "--host") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.host = v;
    } else if (flag == "--port") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.port = static_cast<uint16_t>(std::atoi(v));
    } else if (flag == "--ca") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.tls.ca_bundle_path = v;
    } else if (flag == "--client-cert") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.tls.client_cert_path = v;
    } else if (flag == "--client-key") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.tls.client_key_path = v;
    } else if (flag == "--insecure") {
      args.tls.insecure_skip_verify_for_testing_only = true;
    } else if (flag == "--timeout-ms") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.timeout_ms = std::atoi(v);
    } else if (flag == "--resume-check") {
      args.resume_check = true;
    } else if (flag == "--resume-reject-check") {
      args.resume_reject_check = true;
    } else if (flag == "--reject-server-name") {
      const char* v = next();
      if (!v) return Usage(argv[0]);
      args.reject_server_name = v;
    } else {
      return Usage(argv[0]);
    }
  }
  if (args.host.empty() || args.port == 0) return Usage(argv[0]);

  using egrpc::internal::EventThread;
  using egrpc::internal::TlsClientContext;
  using egrpc::internal::TlsSocket;

  EventThread loop;
  if (!loop.Start()) {
    std::fprintf(stderr, "FAILED: could not start event thread\n");
    return 1;
  }

  if (args.resume_check || args.resume_reject_check) {
    struct ResumeState {
      std::unique_ptr<TlsClientContext> ctx = std::make_unique<TlsClientContext>();
      std::unique_ptr<TlsSocket> sock;
      std::vector<egrpc::internal::ResolvedAddress> addrs;
      egrpc::internal::TimerId deadline = 0;
      egrpc::internal::TimerId ticket_timer = 0;
      int step = 0;
      int total_steps = 3;
      std::vector<int> reused;
      bool rejected_cached = false;
      std::string rejected_error;
      bool done = false;
    };
    auto st = std::make_shared<ResumeState>();
    st->total_steps = args.resume_reject_check ? (args.reject_server_name.empty() ? 1 : 2) : 3;
    std::promise<std::string> done_promise;
    auto result = done_promise.get_future();

    const bool posted = loop.Post([&loop, &args, &done_promise, st]() {
      auto start_step = std::make_shared<std::function<void()>>();
      auto finish = [&loop, &done_promise, st, start_step](const std::string& error) {
        if (st->done) return;
        st->done = true;
        if (st->deadline != 0) loop.CancelTimer(st->deadline);
        if (st->ticket_timer != 0) loop.CancelTimer(st->ticket_timer);
        loop.UnwatchFd();
        if (st->sock) {
          st->sock->Close();
          st->sock.reset();
        }
        st->ctx.reset();
        *start_step = nullptr;  // break self-referential lambda cycle
        done_promise.set_value(error);
      };

      st->deadline = loop.AddTimer(std::chrono::milliseconds(args.timeout_ms),
                                   [finish] { finish("connect timeout"); });

      auto res = egrpc::internal::ResolveBlocking(args.host, args.port);
      if (!res.ok()) {
        finish(res.error);
        return;
      }
      st->addrs = std::move(res.addresses);

      *start_step = [&loop, &args, st, finish, start_step]() {
        if (st->done) return;
        if (st->ticket_timer != 0) {
          loop.CancelTimer(st->ticket_timer);
          st->ticket_timer = 0;
        }
        loop.UnwatchFd();
        if (st->sock) {
          st->sock->Close();
          st->sock.reset();
        }
        const int cur = st->step++;
        const bool expect_reject = args.resume_reject_check && cur == 0;
        egrpc::internal::TlsConfig cfg = args.tls;
        if (expect_reject && !args.reject_server_name.empty()) {
          cfg.server_name_override = args.reject_server_name;
        }
        st->sock = std::make_unique<TlsSocket>();
        if (!st->sock->StartConnect(args.host, st->addrs, cfg, st->ctx.get())) {
          finish("connect start failed: " + st->sock->error());
          return;
        }
        loop.WatchFd(
            st->sock->fd(), [st] { return st->sock->DesiredPollEvents(); },
            [&loop, &args, st, finish, start_step, cur, expect_reject](short) {
              const TlsSocket::IoStatus io = st->sock->ContinueConnect();
              if (io == TlsSocket::IoStatus::kWantRead || io == TlsSocket::IoStatus::kWantWrite) {
                return;
              }
              if (expect_reject) {
                if (io == TlsSocket::IoStatus::kOk) {
                  finish("expected handshake rejection on step 0, but succeeded");
                  return;
                }
                st->rejected_error = st->sock->error();
                st->rejected_cached = st->ctx->has_cached_session();
                if (cur + 1 >= st->total_steps) {
                  finish("");
                } else {
                  loop.ScheduleNextTurn([start_step] { (*start_step)(); });
                }
                return;
              }
              if (io != TlsSocket::IoStatus::kOk) {
                finish("connect failed on step " + std::to_string(cur) + ": " + st->sock->error());
                return;
              }
              if (!st->sock->PeerMatchesHost(args.host) ||
                  st->sock->PeerMatchesHost("not-in-cert.invalid")) {
                finish("cached PeerMatchesHost check failed on step " + std::to_string(cur));
                return;
              }
              st->reused.push_back(st->sock->session_reused() ? 1 : 0);
              if (cur + 1 >= st->total_steps) {
                finish("");
                return;
              }
              if (st->ctx->has_cached_session()) {
                loop.ScheduleNextTurn([start_step] { (*start_step)(); });
                return;
              }
              // Pump post-handshake TLS 1.3 NewSessionTicket records briefly.
              st->ticket_timer =
                  loop.AddTimer(std::chrono::milliseconds(500), [start_step] { (*start_step)(); });
              loop.WatchFd(
                  st->sock->fd(), [] { return static_cast<short>(POLLIN); },
                  [&loop, st, start_step](short) {
                    uint8_t buf[256];
                    size_t n = 0;
                    const TlsSocket::IoStatus r = st->sock->Read(buf, sizeof(buf), &n);
                    if (st->ctx->has_cached_session() || r == TlsSocket::IoStatus::kEof ||
                        r == TlsSocket::IoStatus::kError) {
                      loop.ScheduleNextTurn([start_step] { (*start_step)(); });
                    }
                  });
            });
      };
      (*start_step)();
    });
    if (!posted) {
      std::fprintf(stderr, "FAILED: event thread refused op\n");
      return 1;
    }
    const std::string error = result.get();
    loop.Stop();
    if (!error.empty()) {
      std::fprintf(stderr, "FAILED: %s\n", error.c_str());
      return 1;
    }
    if (args.resume_reject_check) {
      const int next_reused = st->reused.empty() ? -1 : st->reused.front();
      std::printf("REJECTED cached=%d next_reused=%d err=%s\n", st->rejected_cached ? 1 : 0,
                  next_reused, st->rejected_error.c_str());
      return 0;
    }
    std::printf("CONNECTED alpn=h2 reused=");
    for (size_t i = 0; i < st->reused.size(); ++i) {
      std::printf("%s%d", i ? "," : "", st->reused[i]);
    }
    std::printf("\n");
    return 0;
  }

  // Owned by the EventThread after the connect op runs (design §3); the main
  // thread only waits on the future, mirroring condvar completion.
  auto socket = std::make_unique<TlsSocket>();
  std::promise<std::string> done;  // empty string = success
  auto result = done.get_future();

  const bool posted = loop.Post([&loop, &args, &done, sock = socket.get()]() {
    auto finish = [&loop, &done, sock](const std::string& error) {
      loop.UnwatchFd();
      sock->Close();
      done.set_value(error);
    };
    const egrpc::internal::TimerId deadline = loop.AddTimer(
        std::chrono::milliseconds(args.timeout_ms), [finish] { finish("connect timeout"); });

    if (!sock->StartConnect(args.host, args.port, args.tls)) {
      loop.CancelTimer(deadline);
      finish(sock->error());
      return;
    }

    loop.WatchFd(
        sock->fd(), [sock] { return sock->DesiredPollEvents(); },
        [&loop, sock, finish, deadline](short) {
          const TlsSocket::IoStatus st = sock->ContinueConnect();
          if (st == TlsSocket::IoStatus::kWantRead || st == TlsSocket::IoStatus::kWantWrite) {
            return;  // re-armed via DesiredPollEvents on the next poll
          }
          loop.CancelTimer(deadline);
          if (st == TlsSocket::IoStatus::kOk) {
            finish("");
          } else {
            finish(sock->error());
          }
        });
  });
  if (!posted) {
    std::fprintf(stderr, "FAILED: event thread refused op\n");
    return 1;
  }

  const std::string error = result.get();
  loop.Stop();

  if (error.empty()) {
    std::printf("CONNECTED alpn=h2\n");
    return 0;
  }
  std::fprintf(stderr, "FAILED: %s\n", error.c_str());
  return 1;
}
