// egrpc grpcpp shim — grpc::Channel (design §4.5): the opaque handle over
// egrpc::internal::ChannelImpl. Created via grpc::CreateChannel; the
// generated stubs only ever see the ChannelInterface base.
#pragma once

#include <grpcpp/impl/channel_interface.h>
#include <grpcpp/support/status.h>

#include <chrono>
#include <memory>
#include <string>

namespace egrpc {
namespace internal {
class ChannelImpl;
}  // namespace internal
}  // namespace egrpc

namespace grpc {

class CallCredentials;
class ClientContext;
class Channel;
namespace internal {
class ClientStreamRaw;
class RpcMethod;
}  // namespace internal

namespace experimental {
// Upstream: resets the channel's reconnect backoff so that a pending
// reconnect attempt starts now. A no-op on a lame channel.
void ChannelResetConnectionBackoff(Channel* channel);
}  // namespace experimental

class Channel final : public ChannelInterface {
 public:
  ~Channel() override;

  // Upstream introspection. egrpc has no LB policies or service configs: the
  // policy is always "pick_first" and the service config JSON is empty.
  std::string GetLoadBalancingPolicyName() const;
  std::string GetServiceConfigJSON() const;

  // Upstream connectivity API (design §4.4 FSM mapped 1:1 onto
  // grpc_connectivity_state). A lame channel (invalid target, unsupported
  // credentials, ...) reports GRPC_CHANNEL_TRANSIENT_FAILURE forever and its
  // WaitForStateChange() simply waits out the deadline, exactly like
  // upstream's lame channels. Watching a SHUTDOWN channel fails at once.
  grpc_connectivity_state GetState(bool try_to_connect) override;
  Channel* egrpc_as_channel() override { return this; }

  // --- egrpc shim internal, not upstream API -------------------------------
  // The funnel BlockingUnaryCall ends in: sends the context's metadata and
  // the serialized request, blocks until the call closes, deposits response
  // metadata back into *context (design §3: the caller thread blocks in
  // CallCompletion::Wait; the EventThread owns everything else).
  Status BlockingUnaryCallShim(const internal::RpcMethod& method, ClientContext* context,
                               const std::string& request, std::string* response);
  Status BlockingUnaryCallShim(const internal::RpcMethod& method, ClientContext* context,
                               std::string&& request, std::string* response, bool already_framed);

  // The funnel ClientReaderFactory ends in: starts a server-streaming RPC
  // and returns the opaque byte-level stream driver.
  std::unique_ptr<internal::ClientStreamRaw> StartServerStreamShim(
      const internal::RpcMethod& method, ClientContext* context, const std::string& request);
  std::unique_ptr<internal::ClientStreamRaw> StartServerStreamShim(
      const internal::RpcMethod& method, ClientContext* context, std::string&& request,
      bool already_framed);

  // Internal factories used by CreateChannel (src/api/create_channel.cc).
  // A "lame" channel has no transport and fails every call with
  // `lame_status` — how InsecureChannelCredentials and other unsupported
  // configurations surface UNIMPLEMENTED in v0.1 (design §4.5).
  static std::shared_ptr<Channel> FromImpl(std::unique_ptr<egrpc::internal::ChannelImpl> impl,
                                           std::shared_ptr<CallCredentials> call_creds = nullptr);
  static std::shared_ptr<Channel> Lame(Status lame_status);

 private:
  friend void experimental::ChannelResetConnectionBackoff(Channel* channel);

  Channel(std::shared_ptr<egrpc::internal::ChannelImpl> impl, Status lame_status,
          std::shared_ptr<CallCredentials> call_creds = nullptr);

  bool WaitForStateChangeImpl(grpc_connectivity_state last_observed,
                              std::chrono::steady_clock::time_point deadline) override;

  // Shared internally with weak_ptrs held by active ClientReaders and
  // ClientContext TryCancel hooks so readers can safely outlive Channel (§5.7).
  // ~Channel() explicitly calls impl_->Shutdown().
  const std::shared_ptr<egrpc::internal::ChannelImpl> impl_;  // null ⇒ lame
  const Status lame_status_;
  const std::shared_ptr<CallCredentials> call_creds_;
};

}  // namespace grpc
