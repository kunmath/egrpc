// egrpc grpcpp shim — grpc::ChannelInterface (design §4.5): the opaque base
// the generated stubs hold their channel through, plus upstream's
// connectivity API (GetState / WaitForStateChange / WaitForConnected). The
// only implementation is grpc::Channel; the shim entry points
// (BlockingUnaryCall & friends) downcast to it.
#pragma once

#include <grpc/impl/connectivity_state.h>

#include <chrono>

namespace grpc {

namespace internal {

// Converts any std::chrono deadline (upstream accepts
// std::chrono::system_clock::time_point, the type ClientContext::set_deadline
// takes; egrpc also accepts steady_clock and other chrono clocks) to an
// absolute steady_clock deadline, saturating at steady_clock::time_point::max()
// (= "no deadline") instead of overflowing.
template <typename Clock, typename Duration>
std::chrono::steady_clock::time_point ToSteadyDeadline(
    const std::chrono::time_point<Clock, Duration>& deadline) {
  using SteadyTp = std::chrono::steady_clock::time_point;
  if (deadline == std::chrono::time_point<Clock, Duration>::max()) return SteadyTp::max();
  const auto now = Clock::now();
  const auto steady_now = std::chrono::steady_clock::now();
  // Range checks in floating point first: comparing or subtracting
  // `deadline` and `now` in their common (finer) duration type can overflow
  // for coarse, far-future deadlines.
  const double remaining_s = std::chrono::duration<double>(deadline.time_since_epoch()).count() -
                             std::chrono::duration<double>(now.time_since_epoch()).count();
  if (remaining_s >= std::chrono::duration<double>(SteadyTp::max() - steady_now).count()) {
    return SteadyTp::max();
  }
  if (remaining_s <= 0) return steady_now;
  if (remaining_s < 1e6) {  // near deadline: exact integer arithmetic is safe
    if (deadline <= now) return steady_now;
    return steady_now +
           std::chrono::duration_cast<std::chrono::steady_clock::duration>(deadline - now);
  }
  return steady_now + std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                          std::chrono::duration<double>(remaining_s));
}

}  // namespace internal

class ChannelInterface {
 public:
  virtual ~ChannelInterface() = default;

  // Current connectivity state; with try_to_connect, an IDLE channel starts
  // connecting (the returned value is still the pre-connect state).
  virtual grpc_connectivity_state GetState(bool try_to_connect) = 0;

  // Blocks until the state differs from last_observed (true) or the deadline
  // passes (false).
  template <typename T>
  bool WaitForStateChange(grpc_connectivity_state last_observed, T deadline) {
    return WaitForStateChangeImpl(last_observed, internal::ToSteadyDeadline(deadline));
  }

  // Connects if needed and blocks until READY (true) or the deadline passes
  // (false). Same loop as upstream.
  template <typename T>
  bool WaitForConnected(T deadline) {
    grpc_connectivity_state state;
    while ((state = GetState(true)) != GRPC_CHANNEL_READY) {
      if (!WaitForStateChange(state, deadline)) return false;
    }
    return true;
  }

 private:
  virtual bool WaitForStateChangeImpl(grpc_connectivity_state last_observed,
                                      std::chrono::steady_clock::time_point deadline) = 0;
};

}  // namespace grpc
