// egrpc — channel target parsing shared by grpc::CreateCustomChannel and
// egrpc::CreateChannel.
#pragma once

#include <cstdint>
#include <string>

namespace egrpc {
namespace internal {

// Accepts "host:port", "host" (⇒ 443), optionally prefixed "dns:///", and
// bracketed IPv6 ("[::1]:443"; the brackets must hold an address with ':').
// An empty port after ':' ("localhost:", "[::1]:") means 443, as upstream.
// Rejects other schemes, port 0, ports above 65535, and hosts containing
// ASCII control characters, whitespace, or '/'. Returns false on any parse
// failure.
bool ParseChannelTarget(const std::string& target, std::string* host, uint16_t* port);

}  // namespace internal
}  // namespace egrpc
