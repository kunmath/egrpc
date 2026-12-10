// egrpc — unit tests for the request-header builder (design §5.1) and the
// channel's send-size bound (§4.5), the two caller-facing contracts M4's
// shim depends on. Suite "call_headers", wired into ctest via
// egrpc_unit_tests.

#include <algorithm>
#include <optional>
#include <string>

#include "core/call_state.h"
#include "core/channel_impl.h"
#include "doctest/doctest.h"

using egrpc::internal::BuildRequestHeaders;
using egrpc::internal::ChannelImpl;
using egrpc::internal::ChannelOptions;
using egrpc::internal::Http2Session;
using egrpc::internal::StatusCode;
using egrpc::internal::TlsConfig;
using egrpc::internal::ValidateOutgoingMetadata;

namespace {

std::string Find(const Http2Session::HeaderList& headers, const std::string& key) {
  for (const auto& kv : headers) {
    if (kv.first == key) return kv.second;
  }
  return "<missing>";
}

size_t Count(const Http2Session::HeaderList& headers, const std::string& key) {
  return static_cast<size_t>(std::count_if(headers.begin(), headers.end(),
                                           [&](const auto& kv) { return kv.first == key; }));
}

}  // namespace

TEST_SUITE("call_headers") {
  TEST_CASE("metadata keys are lowercased and -bin values base64-encoded unpadded") {
    const auto headers =
        BuildRequestHeaders("h:443", "/pkg.Svc/M", std::nullopt,
                            {{"X-Custom", "v"}, {"Trace-Bin", std::string("\x00\x01", 2)}});
    CHECK(Find(headers, "x-custom") == "v");
    // 0x00 0x01 → "AAE" (unpadded; padded form would be "AAE=").
    CHECK(Find(headers, "trace-bin") == "AAE");
  }

  TEST_CASE("reserved and pseudo-header metadata keys are dropped, not duplicated") {
    const auto headers = BuildRequestHeaders("h:443", "/pkg.Svc/M", std::nullopt,
                                             {{"te", "gzip"},
                                              {"Content-Type", "text/plain"},
                                              {":authority", "evil"},
                                              {"grpc-timeout", "1S"},
                                              {"ok-key", "kept"}});
    CHECK(Count(headers, "te") == 1);
    CHECK(Find(headers, "te") == "trailers");
    CHECK(Count(headers, "content-type") == 1);
    CHECK(Find(headers, "content-type") == "application/grpc");
    CHECK(Count(headers, ":authority") == 1);
    CHECK(Find(headers, ":authority") == "h:443");
    CHECK(Count(headers, "grpc-timeout") == 0);  // no timeout was set
    CHECK(Find(headers, "ok-key") == "kept");
  }

  TEST_CASE("user_agent_prefix is prepended space-separated") {
    const auto plain = BuildRequestHeaders("h:443", "/pkg.Svc/M", std::nullopt, {});
    const auto prefixed = BuildRequestHeaders("h:443", "/pkg.Svc/M", std::nullopt, {}, "my-app/2");
    const std::string base = Find(plain, "user-agent");
    CHECK(base.find("grpc-c++-egrpc/") == 0);
    CHECK(Find(prefixed, "user-agent") == "my-app/2 " + base);
  }

  TEST_CASE("oversize request fails with kResourceExhausted before any I/O") {
    ChannelOptions options;
    options.max_send_message_size = 8;
    // Port 1 on localhost: the check must fire before any connect attempt,
    // so the bogus target is never touched.
    ChannelImpl channel("127.0.0.1", 1, TlsConfig{}, options);
    const auto result = channel.UnaryCall("/pkg.Svc/M", std::string(9, 'x'));
    CHECK(result.code == StatusCode::kResourceExhausted);
    CHECK(result.message == "Sent message larger than max (9 vs. 8)");
  }
  TEST_CASE("ValidateOutgoingMetadata accepts legal keys and values") {
    std::string error;
    CHECK(ValidateOutgoingMetadata({}, &error));
    CHECK(ValidateOutgoingMetadata({{"x-custom", "v"},
                                    {"a.b_c-9", "printable ~!@#$%^&*() value"},
                                    {"empty-value", ""},
                                    {"X-Upper-Key", "lowercased before checking"},
                                    {"trace-bin", std::string("\x00\x01\xff\n", 4)}},
                                   &error));
    CHECK(error.empty());
  }

  TEST_CASE("ValidateOutgoingMetadata rejects illegal key characters") {
    const char* kBadKeys[] = {"has space", "colon:inside", "slash/key", "quote\"",
                              "tab\tkey",  "plus+key",     "\x80high"};
    for (const char* key : kBadKeys) {
      CAPTURE(key);
      std::string error;
      CHECK_FALSE(ValidateOutgoingMetadata({{"ok", "v"}, {key, "v"}}, &error));
      CHECK(error.find("illegal character") != std::string::npos);
    }
  }

  TEST_CASE("ValidateOutgoingMetadata rejects an empty key") {
    std::string error;
    CHECK_FALSE(ValidateOutgoingMetadata({{"", "v"}}, &error));
    CHECK(error.find("empty") != std::string::npos);
  }

  TEST_CASE("ValidateOutgoingMetadata rejects HTTP/2 connection-specific headers") {
    const char* kHopByHop[] = {"connection", "keep-alive", "proxy-connection", "transfer-encoding",
                               "upgrade",    "Connection", "UPGRADE"};
    for (const char* key : kHopByHop) {
      CAPTURE(key);
      std::string error;
      CHECK_FALSE(ValidateOutgoingMetadata({{key, "x"}}, &error));
      CHECK(error.find("connection-specific") != std::string::npos);
    }
  }

  TEST_CASE("ValidateOutgoingMetadata rejects non-printable values on non-bin keys only") {
    const std::string kBadValues[] = {std::string("a\nb"), std::string("tab\there"),
                                      std::string("nul\0x", 5), std::string("del\x7f"),
                                      std::string("utf8 \xc3\xa9")};
    for (const std::string& value : kBadValues) {
      CAPTURE(value);
      std::string error;
      CHECK_FALSE(ValidateOutgoingMetadata({{"x-key", value}}, &error));
      CHECK(error.find("non-printable") != std::string::npos);
      // The same bytes are legal in a -bin value (base64-encoded on the wire).
      std::string bin_error;
      CHECK(ValidateOutgoingMetadata({{"x-key-bin", value}}, &bin_error));
    }
    // Boundaries 0x20 and 0x7E are printable.
    std::string error;
    CHECK(ValidateOutgoingMetadata({{"x-key", " ~"}}, &error));
  }

  TEST_CASE("ValidateOutgoingMetadata skips reserved keys (dropped later, not rejected)") {
    std::string error;
    CHECK(ValidateOutgoingMetadata({{":authority", "evil\n"},
                                    {":path", "/x"},
                                    {"te", "gzip"},
                                    {"Content-Type", "text/plain"},
                                    {"user-agent", "bad\x01agent"},
                                    {"grpc-timeout", "1S"},
                                    {"grpc-encoding", "gzip"},
                                    {"grpc-accept-encoding", "gzip"}},
                                   &error));
    CHECK(error.empty());
  }

  TEST_CASE("illegal metadata fails the call locally with kInternal before any I/O") {
    // Port 1 on localhost: the check must fire before any connect attempt.
    ChannelImpl channel("127.0.0.1", 1, TlsConfig{}, ChannelOptions{});
    const auto bad_key = channel.UnaryCall("/pkg.Svc/M", "req", {{"bad key", "v"}});
    CHECK(bad_key.code == StatusCode::kInternal);
    CHECK(bad_key.message.find("illegal character") != std::string::npos);
    const auto bad_value = channel.UnaryCall("/pkg.Svc/M", "req", {{"x-key", "line\nbreak"}});
    CHECK(bad_value.code == StatusCode::kInternal);
    const auto hop = channel.UnaryCall("/pkg.Svc/M", "req", {{"connection", "close"}});
    CHECK(hop.code == StatusCode::kInternal);
    CHECK(channel.connect_attempts() == 0u);
  }

  TEST_CASE("CallState: malformed grpc-status in trailers-only and trailers maps to kUnknown") {
    SUBCASE("trailers-only") {
      egrpc::internal::CallState call(1024);
      call.OnSubmitted(1);
      call.OnResponseHeaders(
          {{":status", "200"}, {"content-type", "application/grpc"}, {"grpc-status", "abc"}},
          /*end_stream=*/true);
      call.OnClose(0);
      const auto& r = call.Wait();
      CHECK(r.code == StatusCode::kUnknown);
      CHECK(r.message.find("malformed grpc-status") != std::string::npos);
    }
    SUBCASE("ordinary trailers") {
      egrpc::internal::CallState call(1024);
      call.OnSubmitted(1);
      call.OnResponseHeaders({{":status", "200"}, {"content-type", "application/grpc"}},
                             /*end_stream=*/false);
      call.OnTrailers({{"grpc-status", ""}});
      call.OnClose(0);
      const auto& r = call.Wait();
      CHECK(r.code == StatusCode::kUnknown);
      CHECK(r.message.find("malformed grpc-status") != std::string::npos);
    }
  }
}
