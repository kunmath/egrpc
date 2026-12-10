// egrpc grpcpp shim — grpc::Channel over egrpc::internal::ChannelImpl,
// byte-level BlockingUnaryCallRaw, and server-streaming ClientStreamRaw
// (design §4.5, §5.7, §5.8). Everything here runs on caller threads:
// metadata is read out of ClientContext before submission and results are
// written back on the caller's thread (design §3). TryCancel() is safe from
// any thread via weak_ptrs into CallCompletion and ChannelImpl.

#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/impl/call_raw.h>
#include <grpcpp/impl/rpc_method.h>
#include <grpcpp/support/config.h>

#include <atomic>
#include <cassert>
#include <chrono>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "api/client_stream_raw_internal.h"
#include "core/call_state.h"
#include "core/channel_impl.h"
#include "core/grpc_wire.h"

namespace grpc {

std::string Version() { return "1.85.4-egrpc-0.1.0"; }

namespace {

bool IsBinKey(const std::string& key) {
  return key.size() >= 4 && key.compare(key.size() - 4, 4, "-bin") == 0;
}

// Splits a `-bin` header value into its comma-separated elements (an HTTP/2
// peer may coalesce repeated binary headers into one field, §5.1), trimming
// optional ASCII space/tab around each, and base64-decodes each element
// (padded or unpadded) separately. Returns false if any element fails to
// decode; *out is then unspecified.
bool DecodeBinValue(const std::string& value, std::vector<std::string>* out) {
  out->clear();
  size_t start = 0;
  for (;;) {
    const size_t comma = value.find(',', start);
    const size_t end = comma == std::string::npos ? value.size() : comma;
    size_t b = start;
    size_t e = end;
    while (b < e && (value[b] == ' ' || value[b] == '\t')) ++b;
    while (e > b && (value[e - 1] == ' ' || value[e - 1] == '\t')) --e;
    std::string decoded;
    if (!egrpc::internal::Base64Decode(value.substr(b, e - b), &decoded)) return false;
    out->push_back(std::move(decoded));
    if (comma == std::string::npos) return true;
    start = comma + 1;
  }
}

// Received metadata → context storage + string_ref views. `-bin` values
// arrive base64-encoded (§5.1) and are exposed decoded, like upstream; a
// comma-joined `-bin` value yields one entry per element, in order. The core
// already fails a call carrying an undecodable `-bin` value with INTERNAL;
// should one get here anyway it is kept raw (as a single entry) rather than
// silently dropped. multimap nodes are stable, so the views point into the
// storage safely.
void DepositMetadata(const egrpc::internal::Http2Session::HeaderList& in,
                     std::multimap<std::string, std::string>* storage,
                     std::multimap<string_ref, string_ref>* view) {
  if (in.empty() && storage->empty() && view->empty()) return;
  storage->clear();
  view->clear();
  std::vector<std::string> elements;
  for (const auto& kv : in) {
    if (IsBinKey(kv.first) && DecodeBinValue(kv.second, &elements)) {
      for (auto& element : elements) {
        auto it = storage->emplace(kv.first, std::move(element));
        view->emplace(string_ref(it->first), string_ref(it->second));
      }
      continue;
    }
    auto it = storage->emplace(kv.first, kv.second);
    view->emplace(string_ref(it->first), string_ref(it->second));
  }
}

// Converts ClientContext's deadline (steady_clock when set via a non-system
// clock, else wall-clock system_clock) to a steady_clock deadline. Returns
// false if the deadline is already in the past (caller fails fast with
// DEADLINE_EXCEEDED before queuing anything).
bool ComputeDeadline(const std::optional<std::chrono::steady_clock::time_point>& steady_deadline,
                     const std::chrono::system_clock::time_point& wall_deadline,
                     std::optional<std::chrono::steady_clock::time_point>* out) {
  out->reset();
  if (steady_deadline.has_value()) {
    if (*steady_deadline == std::chrono::steady_clock::time_point::max()) return true;
    if (*steady_deadline <= std::chrono::steady_clock::now()) return false;
    *out = *steady_deadline;
    return true;
  }
  if (wall_deadline == std::chrono::system_clock::time_point::max()) return true;
  // Delegate to ToSteadyDeadline so pre-1970 wall clocks cannot overflow
  // `wall_deadline - now` and near-max deadlines get the same 1024 s guard
  // band before EventThread::AddTimer.
  const auto steady_tp = internal::ToSteadyDeadline(wall_deadline);
  if (steady_tp == std::chrono::steady_clock::time_point::max()) return true;
  if (steady_tp <= std::chrono::steady_clock::now()) return false;
  *out = steady_tp;
  return true;
}

// Matches upstream MakeServiceUrlAndMethod (call_creds_util.cc): builds
// service_url = "https://<authority without :443>/<package.Service>" and
// method_name = "<Method>".
void MakeServiceUrlAndMethod(const std::string& authority, const char* full_method_name,
                             std::string* service_url, std::string* method_name) {
  const std::string full = full_method_name != nullptr ? full_method_name : "";
  std::string service;
  const size_t last_slash = full.find_last_of('/');
  if (last_slash == std::string::npos) {
    service.clear();
    method_name->clear();
  } else if (last_slash == 0) {
    service = full;
    method_name->clear();
  } else {
    *method_name = full.substr(last_slash + 1);
    service = full.substr(0, last_slash);
  }
  std::string host_and_port = authority;
  const size_t port_delim = host_and_port.find_last_of(':');
  if (port_delim != std::string::npos && host_and_port.compare(port_delim + 1, 3, "443") == 0 &&
      host_and_port.size() == port_delim + 4) {
    host_and_port.resize(port_delim);
  }
  *service_url = "https://" + host_and_port + service;
}

// Checks whether the call has already been cancelled or passed its deadline.
// Used around synchronous CallCredentials callbacks so a slow or failing
// plugin never masks cancellation or deadline expiry.
Status CheckCancelOrDeadline(const ClientContext& context,
                             const std::optional<std::chrono::steady_clock::time_point>& deadline) {
  if (internal::ClientContextAccess::IsCancelRequested(&context)) {
    return Status(StatusCode::CANCELLED, "Cancelled");
  }
  if (deadline.has_value() && *deadline <= std::chrono::steady_clock::now()) {
    return Status(StatusCode::DEADLINE_EXCEEDED, "Deadline Exceeded");
  }
  return Status();
}

Status ApplyCallCredentials(const std::shared_ptr<CallCredentials>& channel_creds,
                            const std::shared_ptr<CallCredentials>& call_creds,
                            const ClientContext& context,
                            const std::optional<std::chrono::steady_clock::time_point>& deadline,
                            const std::string& authority, const char* full_method_name,
                            egrpc::internal::Http2Session::HeaderList* metadata) {
  if (!channel_creds && !call_creds) return Status();
  std::string service_url;
  std::string method_name;
  MakeServiceUrlAndMethod(authority, full_method_name, &service_url, &method_name);
  internal::SimpleAuthContext auth_ctx;
  std::multimap<std::string, std::string> cred_md;
  const std::function<Status()> check_abort = [&context, &deadline]() {
    return CheckCancelOrDeadline(context, deadline);
  };
  if (channel_creds) {
    Status s = channel_creds->egrpc_apply_metadata(string_ref(service_url), string_ref(method_name),
                                                   auth_ctx, &cred_md, check_abort);
    Status abort_s = check_abort();
    if (!abort_s.ok()) return abort_s;
    if (!s.ok()) return s;
  }
  if (call_creds) {
    Status s = call_creds->egrpc_apply_metadata(string_ref(service_url), string_ref(method_name),
                                                auth_ctx, &cred_md, check_abort);
    Status abort_s = check_abort();
    if (!abort_s.ok()) return abort_s;
    if (!s.ok()) return s;
  }
  metadata->reserve(metadata->size() + cred_md.size());
  for (auto& kv : cred_md) {
    metadata->emplace_back(kv.first, std::move(kv.second));
  }
  return Status();
}

Status ResultToStatus(const egrpc::internal::CallCompletion::Result& result,
                      const std::multimap<std::string, std::string>* trailing_metadata) {
  if (result.code == egrpc::internal::StatusCode::kOk) return Status();
  std::string details;
  if (trailing_metadata != nullptr) {
    auto it = trailing_metadata->find("grpc-status-details-bin");
    if (it != trailing_metadata->end()) details = it->second;
  }
  return Status(static_cast<StatusCode>(result.code), result.message, details);
}

// Allocation-free, noexcept TryCancel trampoline that never keeps either
// CallCompletion or ChannelImpl alive.
void CancelCallTrampoline(const std::shared_ptr<void>& ch_void,
                          const std::shared_ptr<void>& comp_void) noexcept {
  auto comp = std::static_pointer_cast<egrpc::internal::CallCompletion>(comp_void);
  comp->RequestCancel();
  if (ch_void) {
    auto ch = std::static_pointer_cast<egrpc::internal::ChannelImpl>(ch_void);
    ch->CancelCall(comp);
  }
}

}  // namespace

namespace internal {

class ClientStreamRawImpl final : public ClientStreamRaw {
 public:
  ClientStreamRawImpl(ClientContext* context, std::weak_ptr<egrpc::internal::ChannelImpl> channel,
                      uint64_t call_id, std::shared_ptr<egrpc::internal::CallCompletion> completion,
                      uint32_t max_receive_message_size, size_t credit_notify_threshold = 0)
      : context_(context),
        channel_(std::move(channel)),
        call_id_(call_id),
        completion_(std::move(completion)),
        max_receive_message_size_(max_receive_message_size),
        credit_notify_threshold_(credit_notify_threshold) {}

  // Locally-failed reader (lame channel, expired deadline, pre-cancel, ...).
  // `context` may be null; when set, Finish() marks its status local.
  ClientStreamRawImpl(ClientContext* context, Status lame_status)
      : context_(context), saw_eof_(true), lame_status_(std::move(lame_status)) {}

  ~ClientStreamRawImpl() override {
    // §5.8: destroying a ClientReader without Finish() performs non-blocking
    // allocation-free cancel-and-discard and never touches ClientContext*
    // (which may already have been destroyed or out of scope).
    if (!finished_ && completion_) {
      completion_->RequestCancel();
      if (auto ch = channel_.lock()) ch->CancelCall(completion_);
    }
  }

  void WaitForInitialMetadata() override {
    assert(!finished_ && !read_started_ &&
           "WaitForInitialMetadata() is only legal before the first Read()");
    if (lame_status_.has_value() || !completion_) return;
    if (completion_->WaitForInitialMetadata() && context_ != nullptr) {
      context_->egrpc_initial_metadata_received_ = true;
    }
    EnsureInitialMetadataDeposited();
  }

  bool ReadRaw(std::string* response_bytes) override {
    assert(!finished_ && "Read() called after Finish()");
    if (saw_eof_ || lame_status_.has_value() || !completion_) {
      saw_eof_ = true;
      return false;
    }
    read_started_ = true;
#ifndef NDEBUG
    // Single-reader guard lives out-of-line here (never in the public header)
    // so mixed Debug/Release TUs never hit an ODR/ABI layout mismatch.
    const bool already = in_read_.exchange(true, std::memory_order_acq_rel);
    assert(!already && "concurrent ClientReader::Read() is undefined");
    struct Guard {
      std::atomic<bool>& flag;
      ~Guard() { flag.store(false, std::memory_order_release); }
    } guard{in_read_};
#endif
    size_t wire_bytes = 0;
    if (!completion_->PopMessage(response_bytes, &wire_bytes, credit_notify_threshold_)) {
      EnsureInitialMetadataDeposited();
      saw_eof_ = true;
      return false;
    }
    EnsureInitialMetadataDeposited();
    if (wire_bytes > 0) {
      if (auto ch = channel_.lock()) ch->NotifyReadConsumed(call_id_, wire_bytes);
    }
    return true;
  }

  bool NextMessageSize(uint32_t* sz) override {
    assert(!finished_ && "NextMessageSize() called after Finish()");
    // Matches upstream gRPC v1.85.4 ClientReader::NextMessageSize: non-blocking
    // upper bound equal to the channel's max_receive_message_size (returns true
    // even after EOF; returns false only for null out-param or lame reader).
    if (sz == nullptr || lame_status_.has_value() || !completion_) return false;
    *sz = max_receive_message_size_;
    return true;
  }

  void CancelWithError(Status status) override {
    local_error_override_ = std::move(status);
    saw_eof_ = true;
    if (completion_) {
      completion_->RequestCancel();
      if (auto ch = channel_.lock()) ch->CancelCall(completion_);
    }
  }

  Status Finish() override {
    assert(!finished_ && "ClientReader::Finish() called more than once");
    finished_ = true;
    if (lame_status_.has_value()) {
      if (context_ != nullptr) context_->egrpc_status_is_local_ = true;
      return *lame_status_;
    }

    // §5.8: calling Finish() without draining cancels-and-discards so
    // Read-driven HTTP/2 flow control cannot deadlock.
    if (!saw_eof_) {
      if (!completion_->is_done()) {
        completion_->RequestCancel();
        if (auto ch = channel_.lock()) ch->CancelCall(completion_);
      } else {
        completion_->DiscardQueued();
      }
      saw_eof_ = true;
    }

    const egrpc::internal::CallCompletion::Result& r = completion_->Wait();
    completion_->DiscardQueued();

    if (context_ != nullptr) {
      context_->UnbindCancel();
      context_->SetPeer(completion_->peer_shared());
      // A local override (e.g. a response that failed to parse) wins over
      // whatever terminal status the wire produced.
      context_->egrpc_status_is_local_ =
          local_error_override_.has_value() || r.origin == egrpc::internal::StatusOrigin::kLocal;
      if (completion_->initial_metadata_received()) {
        context_->egrpc_initial_metadata_received_ = true;
      }
      if (!initial_metadata_deposited_) {
        DepositMetadata(r.initial_metadata, &context_->recv_initial_metadata_,
                        &context_->recv_initial_view_);
        initial_metadata_deposited_ = true;
      }
      DepositMetadata(r.trailing_metadata, &context_->recv_trailing_metadata_,
                      &context_->recv_trailing_view_);
    }

    if (local_error_override_.has_value()) return *local_error_override_;
    return ResultToStatus(r, context_ != nullptr ? &context_->recv_trailing_metadata_ : nullptr);
  }

 private:
  void EnsureInitialMetadataDeposited() {
    if (initial_metadata_deposited_ || context_ == nullptr || !completion_) return;
    if (completion_->initial_metadata_received()) context_->egrpc_initial_metadata_received_ = true;
    DepositMetadata(completion_->InitialMetadataCopy(), &context_->recv_initial_metadata_,
                    &context_->recv_initial_view_);
    initial_metadata_deposited_ = true;
  }

  ClientContext* context_ = nullptr;
  std::weak_ptr<egrpc::internal::ChannelImpl> channel_;
  uint64_t call_id_ = 0;
  std::shared_ptr<egrpc::internal::CallCompletion> completion_;
  uint32_t max_receive_message_size_ = 0;
  size_t credit_notify_threshold_ = 0;
  bool initial_metadata_deposited_ = false;
  bool read_started_ = false;
  bool saw_eof_ = false;
  bool finished_ = false;
#ifndef NDEBUG
  std::atomic<bool> in_read_{false};
#endif
  std::optional<Status> local_error_override_;
  std::optional<Status> lame_status_;
};

}  // namespace internal

Channel::Channel(std::shared_ptr<egrpc::internal::ChannelImpl> impl, Status lame_status,
                 std::shared_ptr<CallCredentials> call_creds)
    : impl_(std::move(impl)),
      lame_status_(std::move(lame_status)),
      call_creds_(std::move(call_creds)) {}

Channel::~Channel() {
  // Deterministic shutdown on Channel destruction so any surviving
  // ClientReader / TryCancel weak_ptr observers see the channel closed and
  // the EventThread is joined before ~Channel() returns.
  if (impl_) impl_->Shutdown();
}

namespace {

grpc_connectivity_state ToGrpcState(egrpc::internal::ChannelImpl::ConnectivityState s) {
  using CS = egrpc::internal::ChannelImpl::ConnectivityState;
  switch (s) {
    case CS::kIdle:
      return GRPC_CHANNEL_IDLE;
    case CS::kConnecting:
      return GRPC_CHANNEL_CONNECTING;
    case CS::kReady:
      return GRPC_CHANNEL_READY;
    case CS::kTransientFailure:
      return GRPC_CHANNEL_TRANSIENT_FAILURE;
    case CS::kShutdown:
      return GRPC_CHANNEL_SHUTDOWN;
  }
  return GRPC_CHANNEL_SHUTDOWN;
}

// Bounded wait slice so a far-future (or "infinite") deadline never reaches
// condition_variable::wait_until / sleep_until, where steady_clock::max()
// overflows the underlying timespec conversion.
constexpr std::chrono::hours kMaxWaitSlice{1};

std::chrono::steady_clock::time_point NextSlice(std::chrono::steady_clock::time_point deadline) {
  const auto now = std::chrono::steady_clock::now();
  return deadline - now > kMaxWaitSlice ? now + kMaxWaitSlice : deadline;
}

}  // namespace

grpc_connectivity_state Channel::GetState(bool try_to_connect) {
  // Lame channels never change state; upstream reports TRANSIENT_FAILURE.
  if (!impl_) return GRPC_CHANNEL_TRANSIENT_FAILURE;
  const auto state = impl_->state();
  if (try_to_connect && state == egrpc::internal::ChannelImpl::ConnectivityState::kIdle) {
    impl_->RequestConnect();
  }
  return ToGrpcState(state);
}

bool Channel::WaitForStateChangeImpl(grpc_connectivity_state last_observed,
                                     std::chrono::steady_clock::time_point deadline) {
  for (;;) {
    const grpc_connectivity_state state = GetState(false);
    if (state != last_observed) return true;
    // Upstream fails a watch on a SHUTDOWN channel at once: no further
    // change can ever happen.
    if (state == GRPC_CHANNEL_SHUTDOWN) return false;
    if (std::chrono::steady_clock::now() >= deadline) return false;
    const auto slice = NextSlice(deadline);
    if (!impl_) {
      // Upstream lame channels: the state never changes, so wait out the
      // deadline and report "no change".
      std::this_thread::sleep_until(slice);
      continue;
    }
    // ToGrpcState is a bijection, so waiting for a change from the core's
    // current state is waiting for a change from last_observed; a change in
    // between is caught by ChannelImpl comparing under its state lock.
    const auto current = impl_->state();
    if (ToGrpcState(current) != last_observed) return true;
    if (impl_->WaitForStateChange(current, slice)) return true;
  }
}

std::shared_ptr<Channel> Channel::FromImpl(std::unique_ptr<egrpc::internal::ChannelImpl> impl,
                                           std::shared_ptr<CallCredentials> call_creds) {
  return std::shared_ptr<Channel>(
      new Channel(std::shared_ptr<egrpc::internal::ChannelImpl>(std::move(impl)), Status(),
                  std::move(call_creds)));
}

std::shared_ptr<Channel> Channel::Lame(Status lame_status) {
  return std::shared_ptr<Channel>(new Channel(nullptr, std::move(lame_status)));
}

std::string Channel::GetLoadBalancingPolicyName() const { return "pick_first"; }

std::string Channel::GetServiceConfigJSON() const { return std::string(); }

namespace experimental {

void ChannelResetConnectionBackoff(Channel* channel) {
  if (channel != nullptr && channel->impl_) channel->impl_->ResetConnectionBackoff();
}

}  // namespace experimental

Status Channel::BlockingUnaryCallShim(const internal::RpcMethod& method, ClientContext* context,
                                      const std::string& request, std::string* response) {
  std::string copy = request;
  return BlockingUnaryCallShim(method, context, std::move(copy), response,
                               /*already_framed=*/false);
}

Status Channel::BlockingUnaryCallShim(const internal::RpcMethod& method, ClientContext* context,
                                      std::string&& request, std::string* response,
                                      bool already_framed) {
  // Every early return below is a locally-generated status.
  context->egrpc_status_is_local_ = true;
  if (!impl_) return lame_status_;

  std::optional<std::chrono::steady_clock::time_point> deadline;
  if (!ComputeDeadline(context->steady_deadline_, context->deadline_, &deadline)) {
    return Status(StatusCode::DEADLINE_EXCEEDED, "Deadline Exceeded");
  }
  if (context->IsCancelRequested()) {
    return Status(StatusCode::CANCELLED, "Cancelled");
  }

  egrpc::internal::Http2Session::HeaderList metadata;
  if (!context->send_initial_metadata_.empty()) {
    metadata.reserve(context->send_initial_metadata_.size());
    for (const auto& kv : context->send_initial_metadata_) {
      metadata.emplace_back(kv.first, kv.second);
    }
  }
  const std::string& effective_authority =
      !context->authority_.empty() ? context->authority_ : impl_->default_authority();
  if (call_creds_ || context->creds_) {
    Status cred_status = ApplyCallCredentials(call_creds_, context->creds_, *context, deadline,
                                              effective_authority, method.name(), &metadata);
    if (!cred_status.ok()) return cred_status;
  }

  const uint64_t call_id = impl_->AllocateCallId();
  auto completion = std::make_shared<egrpc::internal::CallCompletion>(call_id);
  if (context->BindCancelWeak(impl_, completion, &CancelCallTrampoline)) {
    return Status(StatusCode::CANCELLED, "Cancelled");
  }

  (void)impl_->StartCall(egrpc::internal::CallMode::kUnary, method.name(), std::move(request),
                         std::move(metadata), deadline, call_id, completion,
                         context->wait_for_ready_, context->authority_, already_framed);
  egrpc::internal::CallCompletion::Result& result = completion->WaitMutable();
  context->UnbindCancel();
  context->SetPeer(completion->peer_shared());
  context->egrpc_status_is_local_ = (result.origin == egrpc::internal::StatusOrigin::kLocal);
  if (completion->initial_metadata_received()) context->egrpc_initial_metadata_received_ = true;

  DepositMetadata(result.initial_metadata, &context->recv_initial_metadata_,
                  &context->recv_initial_view_);
  DepositMetadata(result.trailing_metadata, &context->recv_trailing_metadata_,
                  &context->recv_trailing_view_);

  if (result.code == egrpc::internal::StatusCode::kOk) {
    *response = std::move(result.response);
    return Status();
  }
  return ResultToStatus(result, &context->recv_trailing_metadata_);
}

std::unique_ptr<internal::ClientStreamRaw> Channel::StartServerStreamShim(
    const internal::RpcMethod& method, ClientContext* context, const std::string& request) {
  std::string copy = request;
  return StartServerStreamShim(method, context, std::move(copy), /*already_framed=*/false);
}

std::unique_ptr<internal::ClientStreamRaw> Channel::StartServerStreamShim(
    const internal::RpcMethod& method, ClientContext* context, std::string&& request,
    bool already_framed) {
  // Local early returns are marked local by ClientStreamRawImpl::Finish().
  if (!impl_) return std::make_unique<internal::ClientStreamRawImpl>(context, lame_status_);

  std::optional<std::chrono::steady_clock::time_point> deadline;
  if (!ComputeDeadline(context->steady_deadline_, context->deadline_, &deadline)) {
    return std::make_unique<internal::ClientStreamRawImpl>(
        context, Status(StatusCode::DEADLINE_EXCEEDED, "Deadline Exceeded"));
  }
  if (context->IsCancelRequested()) {
    return std::make_unique<internal::ClientStreamRawImpl>(
        context, Status(StatusCode::CANCELLED, "Cancelled"));
  }

  egrpc::internal::Http2Session::HeaderList metadata;
  if (!context->send_initial_metadata_.empty()) {
    metadata.reserve(context->send_initial_metadata_.size());
    for (const auto& kv : context->send_initial_metadata_) {
      metadata.emplace_back(kv.first, kv.second);
    }
  }
  const std::string& effective_authority =
      !context->authority_.empty() ? context->authority_ : impl_->default_authority();
  if (call_creds_ || context->creds_) {
    Status cred_status = ApplyCallCredentials(call_creds_, context->creds_, *context, deadline,
                                              effective_authority, method.name(), &metadata);
    if (!cred_status.ok()) {
      return std::make_unique<internal::ClientStreamRawImpl>(context, std::move(cred_status));
    }
  }

  const uint64_t call_id = impl_->AllocateCallId();
  auto completion = std::make_shared<egrpc::internal::CallCompletion>(call_id);
  if (context->BindCancelWeak(impl_, completion, &CancelCallTrampoline)) {
    return std::make_unique<internal::ClientStreamRawImpl>(
        context, Status(StatusCode::CANCELLED, "Cancelled"));
  }

  (void)impl_->StartCall(egrpc::internal::CallMode::kServerStreaming, method.name(),
                         std::move(request), std::move(metadata), deadline, call_id, completion,
                         context->wait_for_ready_, context->authority_, already_framed);

  const size_t max_recv = impl_->max_receive_message_size();
  const uint32_t max_recv_u32 = max_recv >= std::numeric_limits<uint32_t>::max()
                                    ? std::numeric_limits<uint32_t>::max()
                                    : static_cast<uint32_t>(max_recv);
  const size_t credit_threshold =
      std::max<size_t>(1, static_cast<size_t>(impl_->stream_window_size()) / 4);
  return std::make_unique<internal::ClientStreamRawImpl>(
      context, impl_, call_id, std::move(completion), max_recv_u32, credit_threshold);
}

namespace internal {

Status BlockingUnaryCallRaw(ChannelInterface* channel, const RpcMethod& method,
                            ClientContext* context, const std::string& request,
                            std::string* response) {
  auto* egrpc_channel = channel != nullptr ? channel->egrpc_as_channel() : nullptr;
  if (egrpc_channel == nullptr) {
    ClientContextAccess::MarkStatusLocal(context);
    return Status(StatusCode::INTERNAL, "channel was not created by egrpc's grpc::CreateChannel");
  }
  return egrpc_channel->BlockingUnaryCallShim(method, context, request, response);
}

Status BlockingUnaryCallFramed(ChannelInterface* channel, const RpcMethod& method,
                               ClientContext* context, std::string&& framed_request,
                               std::string* response) {
  auto* egrpc_channel = channel != nullptr ? channel->egrpc_as_channel() : nullptr;
  if (egrpc_channel == nullptr) {
    ClientContextAccess::MarkStatusLocal(context);
    return Status(StatusCode::INTERNAL, "channel was not created by egrpc's grpc::CreateChannel");
  }
  return egrpc_channel->BlockingUnaryCallShim(method, context, std::move(framed_request), response,
                                              /*already_framed=*/true);
}

std::unique_ptr<ClientStreamRaw> MakeClientStreamRawForCompletion(
    ClientContext* context, std::shared_ptr<egrpc::internal::CallCompletion> completion,
    uint32_t max_receive_message_size) {
  return std::make_unique<ClientStreamRawImpl>(context,
                                               std::weak_ptr<egrpc::internal::ChannelImpl>(), 0,
                                               std::move(completion), max_receive_message_size);
}

std::unique_ptr<ClientStreamRaw> StartServerStreamRaw(ChannelInterface* channel,
                                                      const RpcMethod& method,
                                                      ClientContext* context,
                                                      const std::string& request) {
  auto* egrpc_channel = channel != nullptr ? channel->egrpc_as_channel() : nullptr;
  if (egrpc_channel == nullptr) {
    return std::make_unique<ClientStreamRawImpl>(
        context,
        Status(StatusCode::INTERNAL, "channel was not created by egrpc's grpc::CreateChannel"));
  }
  return egrpc_channel->StartServerStreamShim(method, context, request);
}

std::unique_ptr<ClientStreamRaw> StartServerStreamFramed(ChannelInterface* channel,
                                                         const RpcMethod& method,
                                                         ClientContext* context,
                                                         std::string&& framed_request) {
  auto* egrpc_channel = channel != nullptr ? channel->egrpc_as_channel() : nullptr;
  if (egrpc_channel == nullptr) {
    return std::make_unique<ClientStreamRawImpl>(
        context,
        Status(StatusCode::INTERNAL, "channel was not created by egrpc's grpc::CreateChannel"));
  }
  return egrpc_channel->StartServerStreamShim(method, context, std::move(framed_request),
                                              /*already_framed=*/true);
}

}  // namespace internal
}  // namespace grpc
