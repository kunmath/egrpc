// egrpc grpcpp shim — pure byte-level call entry points implemented in
// src/api/channel.cc. Kept free of protobuf headers so libegrpc itself has
// zero protobuf dependency; consumers link protobuf-lite or full protobuf
// according to their generated .pb.{h,cc} files.
#pragma once

#include <grpcpp/support/status.h>

#include <cstdint>
#include <memory>
#include <string>

namespace grpc {

class ChannelInterface;
class ClientContext;

namespace internal {

class RpcMethod;

// Byte-level blocking unary call against a grpc::Channel; `channel` must be
// one (the generated stub can only hold channels created by
// grpc::CreateChannel / egrpc::CreateChannel). Implemented in src/api/channel.cc.
Status BlockingUnaryCallRaw(ChannelInterface* channel, const RpcMethod& method,
                            ClientContext* context, const std::string& request,
                            std::string* response);

// Move-enabled variant taking an already gRPC-framed buffer ([0][len][payload])
// to avoid intermediate copies on the send hot path.
Status BlockingUnaryCallFramed(ChannelInterface* channel, const RpcMethod& method,
                               ClientContext* context, std::string&& framed_request,
                               std::string* response);

// Opaque byte-level server-streaming driver (implemented in src/api/channel.cc).
class ClientStreamRaw {
 public:
  virtual ~ClientStreamRaw() = default;
  virtual void WaitForInitialMetadata() = 0;
  virtual bool ReadRaw(std::string* response_bytes) = 0;
  virtual bool NextMessageSize(uint32_t* sz) = 0;
  virtual void CancelWithError(Status status) = 0;
  virtual Status Finish() = 0;
};

std::unique_ptr<ClientStreamRaw> StartServerStreamRaw(ChannelInterface* channel,
                                                      const RpcMethod& method,
                                                      ClientContext* context,
                                                      const std::string& request);

std::unique_ptr<ClientStreamRaw> StartServerStreamFramed(ChannelInterface* channel,
                                                         const RpcMethod& method,
                                                         ClientContext* context,
                                                         std::string&& framed_request);

}  // namespace internal
}  // namespace grpc
