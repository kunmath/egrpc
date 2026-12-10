// egrpc — gRPC wire-format helpers (design §5.1, §5.5): message framing and
// the receive-path reassembly scanner, grpc-timeout encoding, grpc-message
// percent-decoding, unpadded base64 for -bin metadata, and the HTTP→gRPC
// status mapping table.
//
// Everything here is a pure function or a single-threaded value type: no
// sockets, no clocks, no locks. The EventThread owns any scanner instance
// (design §3); unit tests drive these directly (Ring 1, design §7).
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

namespace egrpc {
namespace internal {

// The 17 canonical gRPC status codes. Values are fixed by the gRPC spec and
// must match upstream grpc::StatusCode (the M4 shim aliases onto this).
enum class StatusCode : int {
  kOk = 0,
  kCancelled = 1,
  kUnknown = 2,
  kInvalidArgument = 3,
  kDeadlineExceeded = 4,
  kNotFound = 5,
  kAlreadyExists = 6,
  kPermissionDenied = 7,
  kResourceExhausted = 8,
  kFailedPrecondition = 9,
  kAborted = 10,
  kOutOfRange = 11,
  kUnimplemented = 12,
  kInternal = 13,
  kUnavailable = 14,
  kDataLoss = 15,
  kUnauthenticated = 16,
};

// HTTP :status → gRPC code fallback used only when trailers carry no
// grpc-status (design §5.5; when grpc-status is present it always wins).
// Unlisted HTTP codes map to kUnknown, matching upstream.
StatusCode HttpStatusToGrpcCode(int http_status);

// Parses a grpc-status trailer value: a base-10 non-negative integer with no
// leading/trailing garbage. Values up to INT32_MAX pass through unchanged
// (including codes above 16, as upstream); larger ones map to kUnknown.
// Returns false on a non-integer (the caller then maps the call to kUnknown
// per §5.5, upstream's malformed-grpc-status fallback).
bool ParseGrpcStatus(const std::string& value, StatusCode* code);

// --- Message framing (§5.1) -------------------------------------------------
// Every gRPC message on the wire is
//   [1-byte compressed flag = 0][4-byte big-endian length][payload].

// Appends the 5-byte prefix for a payload of `payload_len` bytes (flag = 0 —
// egrpc never compresses) to *out.
void AppendGrpcFramePrefix(size_t payload_len, std::string* out);

// Reassembles gRPC messages from HTTP/2 DATA chunks. Messages can span DATA
// frames and coalesce within one, so this is a length-prefix scanner over an
// accumulation buffer bounded by max_message_size (design §4.3).
//
// Usage (EventThread, per call): Feed() every DATA chunk, then drain with
// Next() until it returns false. A Feed() returning false is a terminal
// protocol error — error_code()/error() have the failure, and the scanner
// must not be used further. At end of stream, HasPartialMessage() reports a
// truncated message (caller fails the call with kInternal).
class GrpcMessageScanner {
 public:
  explicit GrpcMessageScanner(size_t max_message_size);

  // Appends bytes; validates any now-complete prefixes. Fails with
  //   kInternal          — compressed flag set (we advertise identity only)
  //                        or malformed flag byte,
  //   kResourceExhausted — declared length > max_message_size (upstream
  //                        parity for "received message larger than max").
  bool Feed(const uint8_t* data, size_t len);

  // Moves the next complete message payload into *message. False when no
  // complete message is buffered (never a protocol error — see Feed).
  bool Next(std::string* message);

  // True if at least one complete message is currently buffered and ready
  // for Next().
  bool HasCompleteMessage() const;

  // If a complete message is buffered, writes its framed wire size (5 + payload
  // length) to *wire_bytes and returns true.
  bool PeekNextWireBytes(size_t* wire_bytes) const;

  // If a complete message is buffered, invokes accept(&payload, wire_bytes);
  // when accept returns true, removes the (typically moved-from) message from
  // the queue and updates buffered_bytes(). Returns true iff a message was
  // consumed.
  template <typename AcceptFn>
  bool ConsumeIf(AcceptFn&& accept) {
    if (failed_ || !has_first_) return false;
    const size_t wire_bytes = 5 + first_completed_.size();
    if (!accept(&first_completed_, wire_bytes)) return false;
    first_completed_.clear();
    buffered_bytes_ -= wire_bytes;
    PromoteFromRawTail();
    return true;
  }

  // True if trailing bytes of an incomplete/truncated frame remain buffered
  // beyond the last complete validated frame.
  bool HasPartialMessage() const;

  // Unconsumed bytes currently retained in the reassembly buffer (both
  // complete-but-undrained frames and any trailing partial frame).
  size_t buffered_bytes() const { return buffered_bytes_; }

  bool failed() const { return failed_; }
  StatusCode error_code() const { return error_code_; }
  const std::string& error() const { return error_; }

 private:
  bool ValidateHeader(uint8_t flag, uint32_t msg_len);
  void PromoteFromRawTail();

  // Cap up-front payload reservation on a 5-byte prefix so a peer cannot force
  // multi-megabyte allocations before sending payload bytes.
  static constexpr size_t kMaxInitialReserve = 64 * 1024;

  const size_t max_message_size_;
  uint8_t hdr_[5]{};
  size_t hdr_len_ = 0;         // 0..5: <5 collecting prefix; ==5 collecting payload
  uint32_t expected_len_ = 0;  // payload bytes expected when hdr_len_ == 5
  std::string current_msg_;    // active only when !has_first_ && raw_tail_.empty()
  // Inline first-message slot for zero-copy unary & un-stalled streaming; any
  // excess frames behind a full delivery queue stay packed in flat raw_tail_
  // (1 byte/wire-byte, avoiding per-message std::string object amplification
  // under §5.4 memory bounds).
  bool has_first_ = false;
  std::string first_completed_;
  std::string raw_tail_;
  size_t raw_pos_ = 0;
  size_t raw_validated_ = 0;
  size_t buffered_bytes_ = 0;  // exact unconsumed wire bytes (5 + payload per frame)
  bool failed_ = false;
  StatusCode error_code_ = StatusCode::kOk;
  std::string error_;
};

// --- Header value encodings (§5.1) -------------------------------------------

// Encodes a deadline-relative timeout as the grpc-timeout header value: the
// most precise unit of n/u/m/S/M/H whose value fits 8 decimal digits, rounded
// UP so the wire deadline is never earlier than the local one. Non-positive
// timeouts encode as "1n" (already expired; the server should fail fast).
std::string EncodeGrpcTimeout(std::chrono::nanoseconds timeout);

// Decodes the percent-encoding of grpc-message. Per spec, decoders are
// lenient: invalid or truncated %XX sequences pass through verbatim.
std::string PercentDecode(const std::string& in);

// Base64 for -bin metadata values: encode without padding (§5.1); decode
// accepts padded and unpadded input (spec requires accepting both). Decode
// returns false on non-base64 characters or an impossible length.
std::string Base64Encode(const std::string& in);
// True if every comma-separated element of a received `-bin` header value
// (optional space/tab around each) is canonical base64, padded or not.
bool IsValidBinHeaderValue(const std::string& value);

bool Base64Decode(const std::string& in, std::string* out);

}  // namespace internal
}  // namespace egrpc
