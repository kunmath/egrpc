// egrpc integration probe: TLS configuration through the public grpcpp shim
// (design §4.1, §4.5) — SslCredentialsOptions (root CAs, in-memory mTLS
// identity) and the ChannelArguments SSL target name override / default
// authority, exercised with one GetFeature call through the unmodified
// generated route_guide stub. Driven by tests/test_tls.py against
// tests/server/route_guide_server.py.
//
// Usage:
//   egrpc_shim_tls_probe --target HOST:PORT [--ca FILE]
//       [--client-cert FILE --client-key FILE] [--ssl-target-name-override NAME]
//       [--default-authority AUTHORITY] [--call-authority AUTHORITY]
//       [--deadline-ms N] [--ignored-args 0|1] [--stream 0|1]
//
// --call-authority sets ClientContext::set_authority on the call.
// --ignored-args 1 also sets the upstream ChannelArguments egrpc stores and
// ignores (LB policy name, service config JSON, gzip compression).
// --stream 1 then runs a ListFeatures stream on the same channel.
//
// Output: "VERSION version=<grpc::Version()>", "PEER_BEFORE peer=<peer>",
// "STATUS code=<numeric gRPC code> message=<message>", then on OK
// "FEATURE name=<name>", then "PEER peer=<ClientContext::peer()>" and
// "DEBUG_ERROR_STRING value=<...>"; with --stream 1 also "STREAM_STATUS
// code=<code> features=<n>" and "STREAM_PEER peer=<peer>". Exit 0 when the
// call ran (pytest asserts the values), 2 on usage error.

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>

#include "route_guide.grpc.pb.h"
#include "route_guide.pb.h"

namespace {

struct Args {
  std::string target;
  std::string ca;
  std::string client_cert;
  std::string client_key;
  std::string ssl_target_name_override;
  std::string default_authority;
  std::string call_authority;
  int deadline_ms = 10000;
  bool ignored_args = false;
  bool stream = false;
};

int Usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s --target HOST:PORT [--ca FILE] [--client-cert FILE --client-key FILE]\n"
               "          [--ssl-target-name-override NAME] [--default-authority A]\n"
               "          [--call-authority A] [--deadline-ms N] [--ignored-args 0|1]\n"
               "          [--stream 0|1]\n",
               argv0);
  return 2;
}

bool ReadFile(const std::string& path, std::string* out) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return false;
  std::stringstream ss;
  ss << in.rdbuf();
  *out = ss.str();
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string flag = argv[i];
    const char* v = (i + 1 < argc) ? argv[i + 1] : nullptr;
    if (v == nullptr) return Usage(argv[0]);
    ++i;
    if (flag == "--target") {
      a.target = v;
    } else if (flag == "--ca") {
      a.ca = v;
    } else if (flag == "--client-cert") {
      a.client_cert = v;
    } else if (flag == "--client-key") {
      a.client_key = v;
    } else if (flag == "--ssl-target-name-override") {
      a.ssl_target_name_override = v;
    } else if (flag == "--default-authority") {
      a.default_authority = v;
    } else if (flag == "--call-authority") {
      a.call_authority = v;
    } else if (flag == "--deadline-ms") {
      a.deadline_ms = std::atoi(v);
    } else if (flag == "--ignored-args") {
      a.ignored_args = std::atoi(v) != 0;
    } else if (flag == "--stream") {
      a.stream = std::atoi(v) != 0;
    } else {
      return Usage(argv[0]);
    }
  }
  if (a.target.empty()) return Usage(argv[0]);

  grpc::SslCredentialsOptions ssl;
  if ((!a.ca.empty() && !ReadFile(a.ca, &ssl.pem_root_certs)) ||
      (!a.client_cert.empty() && !ReadFile(a.client_cert, &ssl.pem_cert_chain)) ||
      (!a.client_key.empty() && !ReadFile(a.client_key, &ssl.pem_private_key))) {
    std::fprintf(stderr, "could not read a PEM file\n");
    return 2;
  }
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 100);
  args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 200);
  if (!a.ssl_target_name_override.empty()) {
    args.SetSslTargetNameOverride(a.ssl_target_name_override);
  }
  if (!a.default_authority.empty()) args.SetString(GRPC_ARG_DEFAULT_AUTHORITY, a.default_authority);
  if (a.ignored_args) {
    args.SetLoadBalancingPolicyName("round_robin");
    args.SetServiceConfigJSON(R"({"loadBalancingConfig":[{"round_robin":{}}]})");
    args.SetCompressionAlgorithm(GRPC_COMPRESS_GZIP);
  }
  std::printf("VERSION version=%s\n", grpc::Version().c_str());

  auto channel = grpc::CreateCustomChannel(a.target, grpc::SslCredentials(ssl), args);
  auto stub = routeguide::RouteGuide::NewStub(channel);

  grpc::ClientContext ctx;
  std::printf("PEER_BEFORE peer=%s\n", ctx.peer().c_str());
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(a.deadline_ms));
  if (!a.call_authority.empty()) ctx.set_authority(a.call_authority);
  routeguide::Point pt;
  pt.set_latitude(1000);
  pt.set_longitude(2000);
  routeguide::Feature feature;
  const grpc::Status s = stub->GetFeature(&ctx, pt, &feature);
  std::printf("STATUS code=%d local=%d message=%s\n", static_cast<int>(s.error_code()),
              ctx.egrpc_status_is_local() ? 1 : 0, s.error_message().c_str());
  if (s.ok()) std::printf("FEATURE name=%s\n", feature.name().c_str());
  std::printf("PEER peer=%s\n", ctx.peer().c_str());
  std::printf("DEBUG_ERROR_STRING value=%s\n", ctx.debug_error_string().c_str());

  if (a.stream) {
    grpc::ClientContext sctx;
    sctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(a.deadline_ms));
    routeguide::Rectangle rect;  // lo.latitude 0: the server's normal 5-feature stream
    auto reader = stub->ListFeatures(&sctx, rect);
    int features = 0;
    routeguide::Feature f;
    while (reader->Read(&f)) ++features;
    const grpc::Status ss = reader->Finish();
    std::printf("STREAM_STATUS code=%d features=%d\n", static_cast<int>(ss.error_code()), features);
    std::printf("STREAM_PEER peer=%s\n", sctx.peer().c_str());
  }
  std::fflush(stdout);
  return 0;
}
