// egrpc — per-RPC call state machine (design §4.3, §5.1, §5.5).
#include "core/call_state.h"

#include <cstdio>
#include <cstdlib>
#include <utility>

namespace egrpc {
namespace internal {

namespace {

// Matches the version in CMakeLists; bumped per release (design §5.1).
constexpr char kUserAgent[] = "grpc-c++-egrpc/0.1.0";

// HTTP/2 error codes referenced by the §5.5 mapping table (protocol
// constants; kept local so this file does not include nghttp2 headers).
constexpr uint32_t kHttp2RefusedStream = 0x7;
constexpr uint32_t kHttp2Cancel = 0x8;
constexpr uint32_t kHttp2EnhanceYourCalm = 0xb;
constexpr uint32_t kHttp2InadequateSecurity = 0xc;

bool IsGrpcContentType(const std::string& value) {
  return value.compare(0, 16, "application/grpc") == 0 &&
         (value.size() == 16 || value[16] == '+' || value[16] == ';');
}

std::string AsciiLower(std::string s) {
  for (char& c : s) {
    if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
  }
  return s;
}

bool IsBinKey(const std::string& key) {
  return key.size() >= 4 && key.compare(key.size() - 4, 4, "-bin") == 0;
}

// Keys the transport owns (§5.1). Caller metadata colliding with these (or
// naming a pseudo-header) would produce a duplicate/misplaced HTTP/2 header
// and fail the whole call opaquely inside nghttp2, so it is dropped here —
// upstream likewise refuses reserved keys rather than sending them.
bool IsReservedMetadataKey(const std::string& key) {
  if (!key.empty() && key[0] == ':') return true;
  static constexpr const char* kReserved[] = {
      "te",           "host",          "content-type",         "user-agent",
      "grpc-timeout", "grpc-encoding", "grpc-accept-encoding",
  };
  for (const char* r : kReserved) {
    if (key == r) return true;
  }
  return false;
}

bool IsLegalKeyChar(char c) {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || c == '_' || c == '.' || c == '-';
}

bool IsConnectionSpecificHeader(const std::string& key) {
  static constexpr const char* kHopByHop[] = {"connection", "keep-alive", "proxy-connection",
                                              "transfer-encoding", "upgrade"};
  for (const char* h : kHopByHop) {
    if (key == h) return true;
  }
  return false;
}

}  // namespace

bool ValidateOutgoingMetadata(const Http2Session::HeaderList& metadata, std::string* error) {
  for (const auto& kv : metadata) {
    const std::string key = AsciiLower(kv.first);
    // Reserved keys are dropped by BuildRequestHeaders, not rejected.
    if (IsReservedMetadataKey(key)) continue;
    if (key.empty()) {
      *error = "metadata key is empty";
      return false;
    }
    for (char c : key) {
      if (!IsLegalKeyChar(c)) {
        *error = "metadata key \"" + key + "\" contains an illegal character";
        return false;
      }
    }
    if (IsConnectionSpecificHeader(key)) {
      *error = "metadata key \"" + key + "\" is a connection-specific HTTP/2 header";
      return false;
    }
    if (IsBinKey(key)) continue;
    for (char c : kv.second) {
      const auto u = static_cast<unsigned char>(c);
      if (u < 0x20 || u > 0x7E) {
        *error = "metadata value for key \"" + key + "\" contains a non-printable character";
        return false;
      }
    }
  }
  return true;
}

std::string FormatUserAgent(const std::string& user_agent_prefix) {
  return user_agent_prefix.empty() ? std::string(kUserAgent) : user_agent_prefix + " " + kUserAgent;
}

size_t EncodeGrpcTimeoutToBuf(std::chrono::nanoseconds timeout, char out[16]) {
  constexpr int64_t kMaxDigits = 99999999;
  const int64_t ns = timeout.count();
  if (ns <= 0) {
    out[0] = '1';
    out[1] = 'n';
    return 2;
  }
  struct Unit {
    char suffix;
    int64_t nanos;
  };
  static constexpr Unit kUnits[] = {
      {'n', 1},          {'u', 1000},          {'m', 1000000},
      {'S', 1000000000}, {'M', 60000000000LL}, {'H', 3600000000000LL},
  };
  int64_t value = kMaxDigits;
  char suffix = 'H';
  for (const Unit& u : kUnits) {
    const int64_t v = ns / u.nanos + (ns % u.nanos != 0 ? 1 : 0);
    if (v <= kMaxDigits) {
      value = v;
      suffix = u.suffix;
      break;
    }
  }
  const int n = std::snprintf(out, 16, "%lld%c", static_cast<long long>(value), suffix);
  return n > 0 ? static_cast<size_t>(n) : 0;
}

Http2Session::HeaderList NormalizeOutgoingMetadata(const Http2Session::HeaderList& metadata) {
  Http2Session::HeaderList out;
  out.reserve(metadata.size());
  for (const auto& kv : metadata) {
    std::string key = AsciiLower(kv.first);
    if (IsReservedMetadataKey(key)) continue;
    std::string value = IsBinKey(key) ? Base64Encode(kv.second) : kv.second;
    out.emplace_back(std::move(key), std::move(value));
  }
  return out;
}

Http2Session::HeaderList BuildRequestHeaders(const std::string& authority,
                                             const std::string& method_path,
                                             std::optional<std::chrono::nanoseconds> timeout,
                                             const Http2Session::HeaderList& metadata,
                                             const std::string& user_agent_prefix) {
  const std::string user_agent =
      user_agent_prefix.empty() ? kUserAgent : user_agent_prefix + " " + kUserAgent;
  Http2Session::HeaderList headers = {
      {":method", "POST"},        {":scheme", "https"},
      {":path", method_path},     {":authority", authority},
      {"te", "trailers"},         {"content-type", "application/grpc"},
      {"user-agent", user_agent}, {"grpc-accept-encoding", "identity"},
  };
  if (timeout.has_value()) {
    headers.emplace_back("grpc-timeout", EncodeGrpcTimeout(*timeout));
  }
  for (const auto& kv : metadata) {
    std::string key = AsciiLower(kv.first);
    if (IsReservedMetadataKey(key)) continue;
    std::string value = IsBinKey(key) ? Base64Encode(kv.second) : kv.second;
    headers.emplace_back(std::move(key), std::move(value));
  }
  return headers;
}

// --- CallCompletion (shared with caller/reader, §5.7) ------------------------

bool CallCompletion::RequestCancel() noexcept {
  std::lock_guard<std::mutex> lock(mu_);
  const bool first = !cancel_requested_;
  cancel_requested_ = true;
  return first;
}

bool CallCompletion::cancel_requested() const {
  std::lock_guard<std::mutex> lock(mu_);
  return cancel_requested_;
}

bool CallCompletion::WaitForInitialMetadata() {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [this] { return initial_metadata_ready_ || done_; });
  return initial_metadata_ready_;
}

bool CallCompletion::initial_metadata_received() const {
  std::lock_guard<std::mutex> lock(mu_);
  return initial_metadata_ready_;
}

Http2Session::HeaderList CallCompletion::InitialMetadataCopy() const {
  std::lock_guard<std::mutex> lock(mu_);
  return initial_metadata_;
}

bool CallCompletion::PopMessage(std::string* payload, size_t* wire_bytes, size_t notify_threshold) {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [this] { return (queue_ && !queue_->empty()) || done_; });
  if (!queue_ || queue_->empty()) return false;
  QueuedMessage msg = std::move(queue_->front());
  queue_->pop_front();
  queued_bytes_ -= msg.wire_bytes;
  *payload = std::move(msg.payload);
  if (wire_bytes != nullptr) {
    if (notify_threshold == 0) {
      *wire_bytes = msg.wire_bytes + unreported_consumed_bytes_;
      unreported_consumed_bytes_ = 0;
      scanner_stalled_ = false;
      credit_wanted_ = false;
    } else {
      unreported_consumed_bytes_ += msg.wire_bytes;
      const bool stall_ready =
          scanner_stalled_ && (queue_->empty() || (queue_->size() <= stall_low_water_msgs_ &&
                                                   queued_bytes_ <= stall_low_water_bytes_));
      if (credit_wanted_ || stall_ready || unreported_consumed_bytes_ >= notify_threshold) {
        *wire_bytes = unreported_consumed_bytes_;
        unreported_consumed_bytes_ = 0;
        if (stall_ready) scanner_stalled_ = false;
        credit_wanted_ = false;
      } else {
        *wire_bytes = 0;
      }
    }
  }
  return true;
}

const CallCompletion::Result& CallCompletion::Wait() {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [this] { return done_; });
  return result_;
}

CallCompletion::Result& CallCompletion::WaitMutable() {
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [this] { return done_; });
  return result_;
}

bool CallCompletion::is_done() const {
  std::lock_guard<std::mutex> lock(mu_);
  return done_;
}

void CallCompletion::DiscardQueued() {
  std::lock_guard<std::mutex> lock(mu_);
  if (queue_) queue_->clear();
  queued_bytes_ = 0;
}

void CallCompletion::DeliverInitialMetadata(Http2Session::HeaderList metadata) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (done_ || initial_metadata_ready_) return;
    initial_metadata_ = std::move(metadata);
    initial_metadata_ready_ = true;
  }
  cv_.notify_all();
}

bool CallCompletion::CanAcceptMessage(size_t next_wire_bytes, size_t max_queued_messages,
                                      size_t max_queued_bytes) const {
  std::lock_guard<std::mutex> lock(mu_);
  if (!queue_ || queue_->empty()) return true;
  if (queue_->size() >= max_queued_messages) return false;
  return next_wire_bytes <= max_queued_bytes && queued_bytes_ <= max_queued_bytes - next_wire_bytes;
}

bool CallCompletion::TryPushMessage(std::string* payload, size_t wire_bytes,
                                    size_t max_queued_messages, size_t max_queued_bytes,
                                    std::pair<size_t, size_t>* depth_out) {
  bool should_notify = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    const size_t qsize = queue_ ? queue_->size() : 0;
    if (done_) {
      if (depth_out != nullptr) *depth_out = {qsize, queued_bytes_};
      return true;
    }
    const bool was_empty = (qsize == 0);
    const bool can_accept =
        was_empty || (qsize < max_queued_messages && wire_bytes <= max_queued_bytes &&
                      queued_bytes_ <= max_queued_bytes - wire_bytes);
    if (!can_accept) {
      scanner_stalled_ = true;
      stall_low_water_msgs_ = max_queued_messages / 2;
      stall_low_water_bytes_ = max_queued_bytes / 2;
      return false;
    }
    if (!queue_) queue_ = std::make_unique<std::deque<QueuedMessage>>();
    queue_->push_back({std::move(*payload), wire_bytes});
    queued_bytes_ += wire_bytes;
    if (depth_out != nullptr) *depth_out = {queue_->size(), queued_bytes_};
    should_notify = was_empty;
  }
  if (should_notify) cv_.notify_one();
  return true;
}

size_t CallCompletion::PullConsumedBytes(bool mark_wakeup_if_zero) {
  std::lock_guard<std::mutex> lock(mu_);
  const size_t bytes = unreported_consumed_bytes_;
  unreported_consumed_bytes_ = 0;
  if (bytes == 0 && mark_wakeup_if_zero) credit_wanted_ = true;
  return bytes;
}

void CallCompletion::MarkReadWakeupNeeded() {
  std::lock_guard<std::mutex> lock(mu_);
  credit_wanted_ = true;
}

std::pair<size_t, size_t> CallCompletion::PushMessage(std::string payload, size_t wire_bytes) {
  std::pair<size_t, size_t> depth;
  bool should_notify = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (done_) return {queue_ ? queue_->size() : 0, queued_bytes_};
    const bool was_empty = !queue_ || queue_->empty();
    if (!queue_) queue_ = std::make_unique<std::deque<QueuedMessage>>();
    queue_->push_back({std::move(payload), wire_bytes});
    queued_bytes_ += wire_bytes;
    depth = {queue_->size(), queued_bytes_};
    should_notify = was_empty;
  }
  if (should_notify) cv_.notify_one();
  return depth;
}

void CallCompletion::Close(Result result, bool discard_queued) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (done_) return;
    if (discard_queued) {
      if (queue_) queue_->clear();
      queued_bytes_ = 0;
    }
    result_ = std::move(result);
    if (result_.initial_metadata.empty() && initial_metadata_ready_) {
      result_.initial_metadata = initial_metadata_;
    }
    done_ = true;
  }
  cv_.notify_all();
}

// --- CallState (EventThread-owned protocol side, §4.3, §5.7) -----------------

CallState::CallState(size_t max_receive_message_size, CallMode mode,
                     std::shared_ptr<CallCompletion> completion, size_t max_queued_messages,
                     size_t max_queued_bytes, Hooks hooks, Listener* listener, uint64_t call_id)
    : mode_(mode),
      max_queued_messages_(max_queued_messages),
      max_queued_bytes_(max_queued_bytes),
      hooks_(std::move(hooks)),
      listener_(listener),
      call_id_(call_id),
      completion_(completion ? std::move(completion) : std::make_shared<CallCompletion>()),
      scanner_(max_receive_message_size) {}

void CallState::OnSubmitted(int32_t stream_id) {
  if (state_ != State::kCreated) return;
  stream_id_ = stream_id;
  state_ = State::kHeadersSent;
}

void CallState::OnResponseHeaders(Http2Session::HeaderList headers, bool end_stream) {
  if (state_ == State::kClosed) return;
  for (const auto& h : headers) {
    if (IsBinKey(h.first) && !IsValidBinHeaderValue(h.second)) {
      OnMalformedBinaryMetadata(h.first);
      return;
    }
  }
  state_ = State::kOpen;
  saw_initial_headers_ = true;

  // Trailers-Only (design §4.3): this HEADERS is simultaneously the
  // trailers; all its metadata is trailing, matching upstream.
  Http2Session::HeaderList initial_metadata;
  Http2Session::HeaderList& metadata = end_stream ? trailing_metadata_ : initial_metadata;

  for (auto& h : headers) {
    if (!h.first.empty() && h.first[0] == ':') {
      if (h.first == ":status") http_status_ = std::atoi(h.second.c_str());
      continue;
    }
    if (h.first == "content-type") {
      content_type_is_grpc_ = IsGrpcContentType(h.second);
      content_type_ = std::move(h.second);
      continue;
    }
    if (end_stream && h.first == "grpc-status") {
      has_grpc_status_ = true;
      StatusCode parsed = StatusCode::kUnknown;
      grpc_status_valid_ = ParseGrpcStatus(h.second, &parsed);
      if (grpc_status_valid_) {
        grpc_status_code_ = parsed;
      } else {
        grpc_status_raw_ = std::move(h.second);
      }
      continue;
    }
    if (end_stream && h.first == "grpc-message") {
      grpc_message_raw_ = std::move(h.second);
      continue;
    }
    metadata.emplace_back(std::move(h));
  }
  if (!end_stream && http_status_ == 200 && content_type_is_grpc_) {
    completion_->DeliverInitialMetadata(std::move(initial_metadata));
  }
  // Final status is computed at OnClose, which nghttp2 fires right after an
  // END_STREAM HEADERS — no completion signal here.
}

void CallState::OnParsedResponseHeaders(Http2Session::ParsedHeaders&& headers, bool end_stream) {
  if (state_ == State::kClosed) return;
  for (const auto& h : headers.metadata) {
    if (IsBinKey(h.first) && !IsValidBinHeaderValue(h.second)) {
      OnMalformedBinaryMetadata(h.first);
      return;
    }
  }
  state_ = State::kOpen;
  saw_initial_headers_ = true;
  http_status_ = headers.http_status;
  if (headers.has_content_type) {
    content_type_is_grpc_ = headers.content_type_is_grpc;
    if (!content_type_is_grpc_) content_type_ = std::move(headers.content_type_raw);
  }
  if (end_stream) {
    if (headers.has_grpc_status) {
      has_grpc_status_ = true;
      grpc_status_valid_ = headers.grpc_status_valid;
      grpc_status_code_ = static_cast<StatusCode>(headers.grpc_status_code);
      if (!grpc_status_valid_) grpc_status_raw_ = std::move(headers.grpc_status_raw);
    }
    if (!headers.grpc_message_raw.empty()) {
      grpc_message_raw_ = std::move(headers.grpc_message_raw);
    }
    if (!headers.metadata.empty()) {
      if (trailing_metadata_.empty()) {
        trailing_metadata_ = std::move(headers.metadata);
      } else {
        for (auto& h : headers.metadata) trailing_metadata_.emplace_back(std::move(h));
      }
    }
    return;
  }
  if (http_status_ == 200 && content_type_is_grpc_) {
    completion_->DeliverInitialMetadata(std::move(headers.metadata));
  }
}

size_t CallState::OnData(const uint8_t* data, size_t len) {
  if (state_ == State::kClosed || scanner_.failed()) return 0;
  // Non-200 or non-gRPC HTTP responses (e.g. a reverse proxy returning 502 with
  // an HTML error body) do not carry gRPC-framed messages. Ignore their DATA so
  // the raw body does not poison scanner_ and mask the §5.5 HTTP status code,
  // and report the ignored byte count so manual-flow streams return credit and
  // drain to END_STREAM instead of stalling.
  if (saw_initial_headers_ && (http_status_ != 200 || !content_type_is_grpc_)) {
    return len;
  }
  if (!scanner_.Feed(data, len)) {
    if (listener_ != nullptr) {
      listener_->OnCallReassemblyBytes(scanner_.buffered_bytes());
    } else if (hooks_.on_reassembly_bytes) {
      hooks_.on_reassembly_bytes(scanner_.buffered_bytes());
    }
    // Framing violation (compressed flag or oversize message): fail the call
    // immediately rather than waiting for the server to close, discard any
    // queued messages, and tell the channel to send RST_STREAM(CANCEL) once
    // the nghttp2 callback unwinds. Still honor an already-requested local
    // cancel or elapsed deadline first (§5.6, §5.7).
    if (!TryPreemptTerminal()) {
      FinalizeAndClose(/*http2_error_code=*/0, /*discard_queued=*/true);
    }
    if (listener_ != nullptr) {
      listener_->OnCallProtocolError(call_id_);
    } else if (hooks_.on_protocol_error) {
      hooks_.on_protocol_error();
    }
    return 0;
  }
  if (listener_ != nullptr) {
    listener_->OnCallReassemblyBytes(scanner_.buffered_bytes());
  } else if (hooks_.on_reassembly_bytes) {
    hooks_.on_reassembly_bytes(scanner_.buffered_bytes());
  }
  DrainScannerToQueue();
  return 0;
}

void CallState::DrainScannerToQueue() {
  if (state_ == State::kClosed) return;
  std::string message;
  if (mode_ == CallMode::kUnary) {
    while (scanner_.Next(&message)) {
      if (++response_count_ == 1) first_response_ = std::move(message);
    }
    return;
  }
  std::pair<size_t, size_t> depth{};
  while (scanner_.ConsumeIf([&](std::string* payload, size_t wire_bytes) {
    return completion_->TryPushMessage(payload, wire_bytes, max_queued_messages_, max_queued_bytes_,
                                       &depth);
  })) {
    if (listener_ != nullptr) {
      listener_->OnCallQueueDepth(depth.first, depth.second);
    } else if (hooks_.on_queue_depth) {
      hooks_.on_queue_depth(depth.first, depth.second);
    }
  }
  if (wire_closed_ && !scanner_.HasCompleteMessage()) {
    FinalizeAndClose(wire_close_error_code_, /*discard_queued=*/false);
  }
}

void CallState::FinalizeDiscarding() {
  if (state_ == State::kClosed) return;
  FinalizeAndClose(wire_close_error_code_, /*discard_queued=*/true);
}

void CallState::OnTrailers(Http2Session::HeaderList trailers) {
  if (state_ == State::kClosed) return;
  for (const auto& h : trailers) {
    if (IsBinKey(h.first) && !IsValidBinHeaderValue(h.second)) {
      OnMalformedBinaryMetadata(h.first);
      return;
    }
  }
  for (auto& h : trailers) {
    if (!h.first.empty() && h.first[0] == ':') continue;
    if (h.first == "grpc-status") {
      has_grpc_status_ = true;
      StatusCode parsed = StatusCode::kUnknown;
      grpc_status_valid_ = ParseGrpcStatus(h.second, &parsed);
      if (grpc_status_valid_) {
        grpc_status_code_ = parsed;
      } else {
        grpc_status_raw_ = std::move(h.second);
      }
      continue;
    }
    if (h.first == "grpc-message") {
      grpc_message_raw_ = std::move(h.second);
      continue;
    }
    trailing_metadata_.emplace_back(std::move(h));
  }
}

void CallState::OnParsedTrailers(Http2Session::ParsedHeaders&& trailers) {
  if (state_ == State::kClosed) return;
  for (const auto& h : trailers.metadata) {
    if (IsBinKey(h.first) && !IsValidBinHeaderValue(h.second)) {
      OnMalformedBinaryMetadata(h.first);
      return;
    }
  }
  if (trailers.has_grpc_status) {
    has_grpc_status_ = true;
    grpc_status_valid_ = trailers.grpc_status_valid;
    grpc_status_code_ = static_cast<StatusCode>(trailers.grpc_status_code);
    if (!grpc_status_valid_) grpc_status_raw_ = std::move(trailers.grpc_status_raw);
  }
  if (!trailers.grpc_message_raw.empty()) {
    grpc_message_raw_ = std::move(trailers.grpc_message_raw);
  }
  if (!trailers.metadata.empty()) {
    if (trailing_metadata_.empty()) {
      trailing_metadata_ = std::move(trailers.metadata);
    } else {
      for (auto& h : trailers.metadata) trailing_metadata_.emplace_back(std::move(h));
    }
  }
}

void CallState::OnMalformedBinaryMetadata(const std::string& key) {
  if (state_ == State::kClosed) return;
  if (!TryPreemptTerminal()) {
    FailLocal(StatusCode::kInternal, "illegal base64 encoding in metadata \"" + key + "\"");
  }
  if (listener_ != nullptr) {
    listener_->OnCallProtocolError(call_id_);
  } else if (hooks_.on_protocol_error) {
    hooks_.on_protocol_error();
  }
}

void CallState::OnMetadataTooLarge() {
  if (state_ == State::kClosed) return;
  if (!TryPreemptTerminal()) {
    FailLocal(StatusCode::kResourceExhausted, "received metadata size exceeds limit");
  }
  if (listener_ != nullptr) {
    listener_->OnCallProtocolError(call_id_);
  } else if (hooks_.on_protocol_error) {
    hooks_.on_protocol_error();
  }
}

void CallState::OnClose(uint32_t http2_error_code) {
  if (state_ == State::kClosed) return;
  wire_closed_ = true;
  wire_close_error_code_ = http2_error_code;
  if (mode_ == CallMode::kServerStreaming) {
    DrainScannerToQueue();
    if (state_ == State::kClosed) return;
    if (!scanner_.failed() && scanner_.HasCompleteMessage()) {
      // Complete messages remain in scanner_ behind a full delivery queue.
      // Keep draining as caller Read()s pop messages without holding an HTTP/2
      // stream slot.
      state_ = State::kDraining;
      return;
    }
  }
  FinalizeAndClose(http2_error_code, /*discard_queued=*/false);
}

void CallState::FailLocal(StatusCode code, std::string message) {
  if (state_ == State::kClosed) return;
  Result result;
  result.code = code;
  result.message = std::move(message);
  result.origin = StatusOrigin::kLocal;
  state_ = State::kClosed;
  completion_->Close(std::move(result), /*discard_queued=*/true);
}

bool CallState::TryPreemptTerminal() {
  if (state_ == State::kClosed || state_ == State::kDraining) return false;
  if (completion_->cancel_requested()) {
    FailLocal(StatusCode::kCancelled, "Cancelled");
    return true;
  }
  if (deadline_.has_value() && std::chrono::steady_clock::now() >= *deadline_) {
    FailLocal(StatusCode::kDeadlineExceeded, "Deadline Exceeded");
    return true;
  }
  return false;
}

void CallState::FinalizeAndClose(uint32_t http2_error_code, bool discard_queued) {
  Result result;
  result.trailing_metadata = std::move(trailing_metadata_);

  // A framing violation poisons the call regardless of trailers (§5.1:
  // flag=1 fails the call with INTERNAL; oversize → RESOURCE_EXHAUSTED).
  if (scanner_.failed()) {
    result.code = scanner_.error_code();
    result.message = scanner_.error();
    result.origin = StatusOrigin::kLocal;
  } else if (has_grpc_status_) {
    // Trailers carrying grpc-status win over everything else (§5.5).
    if (!grpc_status_valid_) {
      // Upstream maps an unparseable grpc-status to UNKNOWN, not INTERNAL.
      result.code = StatusCode::kUnknown;
      result.message = "malformed grpc-status trailer: \"" + grpc_status_raw_ + "\"";
    } else {
      const StatusCode code = grpc_status_code_;
      result.code = code;
      if (!grpc_message_raw_.empty()) result.message = PercentDecode(grpc_message_raw_);
      if (code == StatusCode::kOk) {
        if (scanner_.HasPartialMessage()) {
          result.code = StatusCode::kInternal;
          result.message = "stream ended mid-message (truncated gRPC frame)";
          result.origin = StatusOrigin::kLocal;
        } else if (mode_ == CallMode::kUnary) {
          // OK unary calls must deliver exactly one complete response message;
          // a cardinality violation is UNIMPLEMENTED on the client, matching
          // upstream client_unary_call.h and statuscodes.md.
          if (response_count_ == 0) {
            result.code = StatusCode::kUnimplemented;
            result.message = "No message returned for unary request";
            result.origin = StatusOrigin::kLocal;
          } else if (response_count_ > 1) {
            result.code = StatusCode::kUnimplemented;
            result.message = "unary call received more than one response message";
            result.origin = StatusOrigin::kLocal;
          } else {
            result.response = std::move(first_response_);
          }
        }
      }
    }
  } else if (saw_initial_headers_ && http_status_ != 200) {
    // No grpc-status anywhere: non-200 HTTP status wins over RST_STREAM (e.g.
    // an HTTP proxy returning 404/502/503 and resetting the client upload with
    // RST_STREAM(CANCEL), matching upstream and the M3 §5.5 contract).
    result.code = HttpStatusToGrpcCode(http_status_);
    result.message = "unexpected HTTP status " + std::to_string(http_status_);
  } else if (saw_initial_headers_ && !content_type_is_grpc_) {
    // http-grpc-status-mapping.md: no grpc-status and a non-gRPC
    // content-type falls back to the HTTP status mapping, where 200 → UNKNOWN.
    result.code = StatusCode::kUnknown;
    result.message = "unexpected content-type \"" + content_type_ + "\"";
  } else if (http2_error_code != 0 || peer_reset_) {
    switch (http2_error_code) {
      case 0:
        // PROTOCOL-HTTP2.md: RST_STREAM(NO_ERROR) without a status is INTERNAL.
        result.code = StatusCode::kInternal;
        result.message = "stream reset by server (RST_STREAM NO_ERROR) without grpc-status";
        break;
      case kHttp2RefusedStream:
        result.code = StatusCode::kUnavailable;
        result.message = "stream refused by server (REFUSED_STREAM)";
        break;
      case kHttp2Cancel:
        result.code = StatusCode::kCancelled;
        result.message = "stream cancelled by server (RST_STREAM CANCEL)";
        break;
      case kHttp2EnhanceYourCalm:
        result.code = StatusCode::kResourceExhausted;
        result.message = "stream reset by server (RST_STREAM ENHANCE_YOUR_CALM)";
        break;
      case kHttp2InadequateSecurity:
        result.code = StatusCode::kPermissionDenied;
        result.message = "stream reset by server (RST_STREAM INADEQUATE_SECURITY)";
        break;
      default:
        result.code = StatusCode::kInternal;
        result.message = "stream reset, HTTP/2 error code " + std::to_string(http2_error_code);
        break;
    }
  } else if (scanner_.HasPartialMessage()) {
    // Clean close mid-message without grpc-status is a framing error.
    result.code = StatusCode::kInternal;
    result.message = "stream ended mid-message (truncated gRPC frame)";
    result.origin = StatusOrigin::kLocal;
  } else {
    // Clean close without grpc-status (HTTP 200 maps to UNKNOWN per §5.5).
    result.code = StatusCode::kUnknown;
    result.message = "server closed stream without grpc-status";
  }

  state_ = State::kClosed;
  completion_->Close(std::move(result), discard_queued);
}

}  // namespace internal
}  // namespace egrpc
