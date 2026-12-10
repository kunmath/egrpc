// egrpc grpcpp shim — serialization (design §4.5): the
// SerializationTraits-equivalent specialized for protobuf-lite MessageLite,
// plus the grpc::protobuf aliases the generated code names. Everything here
// is deliberately byte-string based — no ByteBuffer plumbing, no reflection
// — so protobuf-lite is sufficient (design §4.5: LITE_RUNTIME).
#pragma once

#include <google/protobuf/message_lite.h>
#include <grpcpp/support/status.h>

#include <cstdint>
#include <limits>
#include <string>
#include <type_traits>

namespace grpc {

namespace protobuf {
using MessageLite = ::google::protobuf::MessageLite;
}  // namespace protobuf

template <class T, class Enable = void>
class SerializationTraits;

template <class T>
class SerializationTraits<
    T, typename std::enable_if<std::is_base_of<protobuf::MessageLite, T>::value>::type> {
 public:
  static Status Serialize(const protobuf::MessageLite& msg, std::string* out) {
    if (!msg.SerializeToString(out)) {
      return Status(StatusCode::INTERNAL, "failed to serialize request message");
    }
    return Status();
  }

  // Serializes directly into a gRPC-framed buffer ([0][4-byte BE len][payload])
  // in a single allocation so the transport can move it without copying.
  static Status SerializeFramed(const protobuf::MessageLite& msg, std::string* out) {
    if (!msg.IsInitialized()) {
      return Status(StatusCode::INTERNAL, "failed to serialize request message");
    }
    const size_t payload_size = msg.ByteSizeLong();
    if (payload_size > static_cast<size_t>(std::numeric_limits<int>::max())) {
      return Status(StatusCode::INTERNAL, "failed to serialize request message");
    }
    out->resize(5 + payload_size);
    char* p = &(*out)[0];
    const uint32_t len = static_cast<uint32_t>(payload_size);
    p[0] = 0;
    p[1] = static_cast<char>((len >> 24) & 0xff);
    p[2] = static_cast<char>((len >> 16) & 0xff);
    p[3] = static_cast<char>((len >> 8) & 0xff);
    p[4] = static_cast<char>(len & 0xff);
    uint8_t* dst = reinterpret_cast<uint8_t*>(p + 5);
    uint8_t* end = msg.SerializeWithCachedSizesToArray(dst);
    if (static_cast<size_t>(end - dst) != payload_size) {
      out->clear();
      return Status(StatusCode::INTERNAL, "failed to serialize request message");
    }
    return Status();
  }

  static Status Deserialize(const std::string& bytes, protobuf::MessageLite* msg) {
    if (!msg->ParseFromString(bytes)) {
      return Status(StatusCode::INTERNAL, "failed to parse response message");
    }
    return Status();
  }
};

}  // namespace grpc
