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
//       [--deadline-ms N]
//
// --call-authority sets ClientContext::set_authority on the call.
//
// Output: "STATUS code=<numeric gRPC code> message=<message>", then on OK
// "FEATURE name=<name>". Exit 0 when the call ran (pytest asserts the
// values), 2 on usage error.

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
};

int Usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s --target HOST:PORT [--ca FILE] [--client-cert FILE --client-key FILE]\n"
               "          [--ssl-target-name-override NAME] [--default-authority A]\n"
               "          [--call-authority A] [--deadline-ms N]\n",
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

  auto channel = grpc::CreateCustomChannel(a.target, grpc::SslCredentials(ssl), args);
  auto stub = routeguide::RouteGuide::NewStub(channel);

  grpc::ClientContext ctx;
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
  std::fflush(stdout);
  return 0;
}
