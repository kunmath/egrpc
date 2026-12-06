// egrpc — the credential/ChannelArguments → TlsConfig/ChannelOptions mapping
// behind grpc::CreateCustomChannel (design §4.5), exposed for unit tests.
#pragma once

#include <grpcpp/security/credentials.h>
#include <grpcpp/support/channel_arguments.h>
#include <grpcpp/support/status.h>

#include <cstdint>
#include <memory>
#include <string>

#include "core/channel_impl.h"
#include "transport/tls_socket.h"

namespace egrpc {
namespace internal {

struct ShimChannelSetup {
  std::string host;
  uint16_t port = 0;
  TlsConfig tls;
  ChannelOptions options;
  std::shared_ptr<grpc::CallCredentials> call_creds;
};

// Fills *out from the arguments of CreateCustomChannel. Returns OK, or the
// status a lame channel should fail every call with.
grpc::Status BuildShimChannelSetup(const std::string& target,
                                   const std::shared_ptr<grpc::ChannelCredentials>& creds,
                                   const grpc::ChannelArguments& args, ShimChannelSetup* out);

}  // namespace internal
}  // namespace egrpc
