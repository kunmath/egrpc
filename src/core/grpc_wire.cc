// egrpc — gRPC wire-format helpers (design §5.1, §5.5). See grpc_wire.h.
#include "core/grpc_wire.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <limits>

namespace egrpc {
namespace internal {

namespace {

// grpc-timeout values must fit 8 decimal digits (§5.1).
constexpr int64_t kMaxTimeoutDigitsValue = 99999999;

uint32_t ReadBigEndian32(const uint8_t* p) {
  return (static_cast<uint32_t>(p[0]) << 24) | (static_cast<uint32_t>(p[1]) << 16) |
         (static_cast<uint32_t>(p[2]) << 8) | static_cast<uint32_t>(p[3]);
}

int HexDigit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

constexpr char kBase64Chars[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

int Base64Value(char c) {
  if (c >= 'A' && c <= 'Z') return c - 'A';
  if (c >= 'a' && c <= 'z') return c - 'a' + 26;
  if (c >= '0' && c <= '9') return c - '0' + 52;
  if (c == '+') return 62;
  if (c == '/') return 63;
  return -1;
}

}  // namespace

StatusCode HttpStatusToGrpcCode(int http_status) {
  switch (http_status) {
    case 400:
      return StatusCode::kInternal;
    case 401:
      return StatusCode::kUnauthenticated;
    case 403:
      return StatusCode::kPermissionDenied;
    case 404:
      return StatusCode::kUnimplemented;
    case 429:
    case 502:
    case 503:
    case 504:
      return StatusCode::kUnavailable;
    default:
      return StatusCode::kUnknown;
  }
}

bool ParseGrpcStatus(const std::string& value, StatusCode* code) {
  if (value.empty() || value.size() > 10) return false;
  int64_t n = 0;
  for (char c : value) {
    if (c < '0' || c > '9') return false;
    n = n * 10 + (c - '0');
  }
  // Out-of-range codes pass through like upstream; only values that do not
  // fit an int collapse to UNKNOWN.
  *code = (n <= INT32_MAX) ? static_cast<StatusCode>(n) : StatusCode::kUnknown;
  return true;
}

void AppendGrpcFramePrefix(size_t payload_len, std::string* out) {
  assert(payload_len <= std::numeric_limits<uint32_t>::max());
  const uint32_t len = static_cast<uint32_t>(payload_len);
  const char prefix[5] = {
      0,  // compressed flag: egrpc never compresses (§5.1)
      static_cast<char>((len >> 24) & 0xff),
      static_cast<char>((len >> 16) & 0xff),
      static_cast<char>((len >> 8) & 0xff),
      static_cast<char>(len & 0xff),
  };
  out->append(prefix, sizeof(prefix));
}

GrpcMessageScanner::GrpcMessageScanner(size_t max_message_size)
    : max_message_size_(max_message_size) {}

bool GrpcMessageScanner::ValidateHeader(uint8_t flag, uint32_t msg_len) {
  if (flag == 1) {
    failed_ = true;
    error_code_ = StatusCode::kInternal;
    error_ = "compressed message received but compression is not supported";
    return false;
  }
  if (flag != 0) {
    failed_ = true;
    error_code_ = StatusCode::kInternal;
    error_ = "malformed gRPC message: invalid compressed flag " + std::to_string(flag);
    return false;
  }
  if (msg_len > max_message_size_) {
    failed_ = true;
    error_code_ = StatusCode::kResourceExhausted;
    error_ = "received message of " + std::to_string(msg_len) +
             " bytes exceeds max_receive_message_size (" + std::to_string(max_message_size_) + ")";
    return false;
  }
  return true;
}

bool GrpcMessageScanner::Feed(const uint8_t* data, size_t len) {
  if (failed_) return false;
  size_t offset = 0;

  // Phase A: fast path when no completed message is waiting (raw_tail_ is empty).
  if (!has_first_ && offset < len) {
    if (hdr_len_ == 0 && len - offset >= 5) {
      const uint8_t flag = data[offset];
      const uint32_t msg_len = ReadBigEndian32(data + offset + 1);
      if (!ValidateHeader(flag, msg_len)) return false;
      offset += 5;
      if (len - offset >= static_cast<size_t>(msg_len)) {
        // Entire message fits in this chunk: single copy straight into slot.
        first_completed_.assign(reinterpret_cast<const char*>(data + offset), msg_len);
        has_first_ = true;
        buffered_bytes_ += 5 + static_cast<size_t>(msg_len);
        offset += msg_len;
      } else {
        // Multi-chunk message: cap initial reserve so a 5-byte prefix alone
        // cannot trigger multi-megabyte allocation before payload arrives.
        hdr_len_ = 5;
        expected_len_ = msg_len;
        current_msg_.clear();
        current_msg_.reserve(std::min<size_t>(msg_len, kMaxInitialReserve));
        const size_t take = len - offset;
        if (take > 0) {
          current_msg_.append(reinterpret_cast<const char*>(data + offset), take);
        }
        buffered_bytes_ += 5 + take;
        return true;
      }
    } else if (hdr_len_ < 5) {
      const size_t need = 5 - hdr_len_;
      const size_t take = std::min(need, len - offset);
      std::memcpy(hdr_ + hdr_len_, data + offset, take);
      hdr_len_ += take;
      buffered_bytes_ += take;
      offset += take;
      if (hdr_len_ < 5) return true;

      const uint8_t flag = hdr_[0];
      const uint32_t msg_len = ReadBigEndian32(hdr_ + 1);
      if (!ValidateHeader(flag, msg_len)) return false;
      if (msg_len == 0) {
        first_completed_.clear();
        has_first_ = true;
        hdr_len_ = 0;
        expected_len_ = 0;
      } else {
        expected_len_ = msg_len;
        current_msg_.clear();
        current_msg_.reserve(std::min<size_t>(msg_len, kMaxInitialReserve));
      }
    }

    if (!has_first_ && hdr_len_ == 5 && offset < len) {
      const size_t need = static_cast<size_t>(expected_len_) - current_msg_.size();
      const size_t take = std::min(need, len - offset);
      current_msg_.append(reinterpret_cast<const char*>(data + offset), take);
      buffered_bytes_ += take;
      offset += take;
      if (current_msg_.size() == static_cast<size_t>(expected_len_)) {
        first_completed_ = std::move(current_msg_);
        current_msg_.clear();
        has_first_ = true;
        hdr_len_ = 0;
        expected_len_ = 0;
      }
    }
  }

  // Phase B: backlog bytes (has_first_ is already populated). Retain raw wire
  // bytes compactly in raw_tail_ without materializing per-message std::strings,
  // validating prefixes incrementally in O(N) total time.
  if (offset < len) {
    const size_t rem = len - offset;
    raw_tail_.append(reinterpret_cast<const char*>(data + offset), rem);
    buffered_bytes_ += rem;

    size_t v = (raw_validated_ > raw_pos_) ? raw_validated_ : raw_pos_;
    while (raw_tail_.size() - v >= 5) {
      const uint8_t flag = static_cast<uint8_t>(raw_tail_[v]);
      const uint32_t msg_len =
          ReadBigEndian32(reinterpret_cast<const uint8_t*>(raw_tail_.data() + v + 1));
      if (!ValidateHeader(flag, msg_len)) return false;
      if (raw_tail_.size() - v - 5 < static_cast<size_t>(msg_len)) break;
      v += 5 + static_cast<size_t>(msg_len);
    }
    raw_validated_ = v;
  }
  return true;
}

void GrpcMessageScanner::PromoteFromRawTail() {
  has_first_ = false;
  if (raw_pos_ >= raw_tail_.size()) return;

  const size_t avail = raw_tail_.size() - raw_pos_;
  if (avail >= 5) {
    const uint32_t msg_len =
        ReadBigEndian32(reinterpret_cast<const uint8_t*>(raw_tail_.data() + raw_pos_ + 1));
    if (avail - 5 >= static_cast<size_t>(msg_len)) {
      first_completed_.assign(raw_tail_, raw_pos_ + 5, msg_len);
      has_first_ = true;
      raw_pos_ += 5 + static_cast<size_t>(msg_len);
      if (raw_validated_ < raw_pos_) raw_validated_ = raw_pos_;

      if (raw_pos_ == raw_tail_.size()) {
        raw_tail_.clear();
        raw_pos_ = 0;
        raw_validated_ = 0;
      } else if (raw_pos_ >= 65536 && raw_pos_ >= raw_tail_.size() / 2) {
        raw_tail_.erase(0, raw_pos_);
        raw_validated_ = (raw_validated_ > raw_pos_) ? (raw_validated_ - raw_pos_) : 0;
        raw_pos_ = 0;
      }
      return;
    }
  }

  // Only a trailing partial frame remains in raw_tail_: move it into the active
  // header/payload fields so the fast path resumes cleanly on the next Feed().
  if (avail < 5) {
    std::memcpy(hdr_, raw_tail_.data() + raw_pos_, avail);
    hdr_len_ = avail;
    expected_len_ = 0;
  } else {
    std::memcpy(hdr_, raw_tail_.data() + raw_pos_, 5);
    hdr_len_ = 5;
    expected_len_ = ReadBigEndian32(hdr_ + 1);
    current_msg_.clear();
    current_msg_.reserve(std::min<size_t>(expected_len_, kMaxInitialReserve));
    if (avail > 5) {
      current_msg_.append(raw_tail_.data() + raw_pos_ + 5, avail - 5);
    }
  }
  raw_tail_.clear();
  raw_pos_ = 0;
  raw_validated_ = 0;
}

bool GrpcMessageScanner::Next(std::string* message) {
  if (failed_ || !has_first_) return false;
  *message = std::move(first_completed_);
  first_completed_.clear();
  buffered_bytes_ -= 5 + message->size();
  PromoteFromRawTail();
  return true;
}

bool GrpcMessageScanner::HasCompleteMessage() const { return !failed_ && has_first_; }

bool GrpcMessageScanner::PeekNextWireBytes(size_t* wire_bytes) const {
  if (failed_ || !has_first_) return false;
  *wire_bytes = 5 + first_completed_.size();
  return true;
}

bool GrpcMessageScanner::HasPartialMessage() const {
  return !failed_ && (hdr_len_ > 0 || raw_tail_.size() > raw_validated_);
}

std::string EncodeGrpcTimeout(std::chrono::nanoseconds timeout) {
  int64_t ns = timeout.count();
  if (ns <= 0) return "1n";

  struct Unit {
    char suffix;
    int64_t nanos;
  };
  // Most precise first; the first whose (rounded-up) value fits 8 digits
  // wins. Hours always fit: int64 nanoseconds max ≈ 2.6e6 hours.
  static constexpr Unit kUnits[] = {
      {'n', 1},          {'u', 1000},          {'m', 1000000},
      {'S', 1000000000}, {'M', 60000000000LL}, {'H', 3600000000000LL},
  };
  for (const Unit& u : kUnits) {
    const int64_t value = ns / u.nanos + (ns % u.nanos != 0 ? 1 : 0);  // round up
    if (value <= kMaxTimeoutDigitsValue) {
      return std::to_string(value) + u.suffix;
    }
  }
  return std::to_string(kMaxTimeoutDigitsValue) + 'H';  // ~11408 years; clamp
}

std::string PercentDecode(const std::string& in) {
  std::string out;
  out.reserve(in.size());
  for (size_t i = 0; i < in.size(); ++i) {
    if (in[i] == '%' && i + 2 < in.size()) {
      const int hi = HexDigit(in[i + 1]);
      const int lo = HexDigit(in[i + 2]);
      if (hi >= 0 && lo >= 0) {
        out.push_back(static_cast<char>(hi * 16 + lo));
        i += 2;
        continue;
      }
    }
    out.push_back(in[i]);  // invalid/truncated sequences pass through (§5.1)
  }
  return out;
}

std::string Base64Encode(const std::string& in) {
  std::string out;
  out.reserve((in.size() + 2) / 3 * 4);
  size_t i = 0;
  for (; i + 3 <= in.size(); i += 3) {
    const uint32_t v = (static_cast<uint8_t>(in[i]) << 16) |
                       (static_cast<uint8_t>(in[i + 1]) << 8) | static_cast<uint8_t>(in[i + 2]);
    out.push_back(kBase64Chars[(v >> 18) & 0x3f]);
    out.push_back(kBase64Chars[(v >> 12) & 0x3f]);
    out.push_back(kBase64Chars[(v >> 6) & 0x3f]);
    out.push_back(kBase64Chars[v & 0x3f]);
  }
  const size_t rest = in.size() - i;
  if (rest == 1) {
    const uint32_t v = static_cast<uint8_t>(in[i]) << 16;
    out.push_back(kBase64Chars[(v >> 18) & 0x3f]);
    out.push_back(kBase64Chars[(v >> 12) & 0x3f]);
  } else if (rest == 2) {
    const uint32_t v = (static_cast<uint8_t>(in[i]) << 16) | (static_cast<uint8_t>(in[i + 1]) << 8);
    out.push_back(kBase64Chars[(v >> 18) & 0x3f]);
    out.push_back(kBase64Chars[(v >> 12) & 0x3f]);
    out.push_back(kBase64Chars[(v >> 6) & 0x3f]);
  }
  return out;  // no padding (§5.1)
}

bool Base64Decode(const std::string& in, std::string* out) {
  // Accept padded and unpadded input: strip up to two trailing '='. Padded
  // input must be a whole number of 4-char quanta and the padding must
  // exactly complete the final quantum ("AA==", "AAA="; not "AA=", "AAAA=").
  size_t len = in.size();
  int pad = 0;
  while (len > 0 && pad < 2 && in[len - 1] == '=') {
    --len;
    ++pad;
  }
  if (len % 4 == 1) return false;  // impossible base64 length
  if (pad > 0 && (in.size() % 4 != 0 || static_cast<int>((4 - len % 4) % 4) != pad)) {
    return false;
  }

  out->clear();
  out->reserve(len / 4 * 3 + 2);
  uint32_t acc = 0;
  int bits = 0;
  for (size_t i = 0; i < len; ++i) {
    const int v = Base64Value(in[i]);
    if (v < 0) return false;
    acc = (acc << 6) | static_cast<uint32_t>(v);
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out->push_back(static_cast<char>((acc >> bits) & 0xff));
    }
  }
  // The leftover bits of a partial final quantum must be zero ("AB" is
  // not canonical base64; upstream rejects it).
  if (bits > 0 && (acc & ((1u << bits) - 1)) != 0) return false;
  return true;
}

bool IsValidBinHeaderValue(const std::string& value) {
  size_t start = 0;
  std::string scratch;
  for (;;) {
    const size_t comma = value.find(',', start);
    const size_t end = comma == std::string::npos ? value.size() : comma;
    size_t b = start;
    size_t e = end;
    while (b < e && (value[b] == ' ' || value[b] == '\t')) ++b;
    while (e > b && (value[e - 1] == ' ' || value[e - 1] == '\t')) --e;
    if (!Base64Decode(value.substr(b, e - b), &scratch)) return false;
    if (comma == std::string::npos) return true;
    start = comma + 1;
  }
}

}  // namespace internal
}  // namespace egrpc
