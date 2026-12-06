// egrpc grpcpp shim — grpc::string / grpc::to_string aliases and legacy macros
// matching upstream <grpcpp/support/config.h>. Header-only.
#pragma once

#include <string>

#ifndef GRPC_OVERRIDE
#define GRPC_OVERRIDE override
#endif
#ifndef GRPC_FINAL
#define GRPC_FINAL final
#endif

namespace grpc {

using std::string;
using std::to_string;

// Upstream: the gRPC library version. egrpc reports the upstream grpc++
// version it mirrors plus its own: "1.85.4-egrpc-0.1.0".
std::string Version();

}  // namespace grpc
