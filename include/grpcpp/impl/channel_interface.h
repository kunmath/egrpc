// egrpc grpcpp shim — grpc::ChannelInterface (design §4.5): the opaque base
// the generated stubs hold their channel through, plus upstream's
// connectivity API (GetState / WaitForStateChange / WaitForConnected). The
// only implementation is grpc::Channel; the shim entry points
// (BlockingUnaryCall & friends) downcast to it.
#pragma once

#include <grpc/impl/connectivity_state.h>

#include <chrono>
#include <cmath>
#include <type_traits>

namespace grpc {

class Channel;

namespace internal {

// Direct fast-path for native steady_clock::time_point: zero extra clock reads
// and zero rounding. Saturates within 1024 s of SteadyTp::max() so downstream
// `steady_clock::now() + (deadline - now)` in EventThread::AddTimer can never
// overflow signed int64_t between two clock reads.
inline std::chrono::steady_clock::time_point ToSteadyDeadline(
    std::chrono::steady_clock::time_point deadline) {
  using SteadyTp = std::chrono::steady_clock::time_point;
  if (deadline >= SteadyTp::max() - std::chrono::seconds(1024)) return SteadyTp::max();
  return deadline;
}

// Exact integer fast-path for native system_clock::time_point: zero floats,
// overflow-safe on pre-1970 wall clocks, and enforces the same 1024 s guard
// band before SteadyTp::max().
inline std::chrono::steady_clock::time_point ToSteadyDeadline(
    std::chrono::system_clock::time_point deadline) {
  using SteadyTp = std::chrono::steady_clock::time_point;
  using SteadyDur = std::chrono::steady_clock::duration;
  using SysDur = std::chrono::system_clock::duration;
  if (deadline == std::chrono::system_clock::time_point::max()) return SteadyTp::max();
  const auto now = std::chrono::system_clock::now();
  const auto steady_now = std::chrono::steady_clock::now();
  if (deadline <= now) return steady_now;
  const SysDur now_d = now.time_since_epoch();
  const SysDur dl_d = deadline.time_since_epoch();
  if (now_d < SysDur::zero() && dl_d > SysDur::max() + now_d) return SteadyTp::max();
  const SteadyTp safe_max = SteadyTp::max() - std::chrono::seconds(1024);
  const SteadyDur max_rem = safe_max - steady_now;
  const SysDur diff = deadline - now;
  // Compare in SysDur before widening to SteadyDur so a coarser system_clock
  // (e.g. microseconds) cannot overflow when converted to nanoseconds.
  if (diff >= std::chrono::duration_cast<SysDur>(max_rem)) return SteadyTp::max();
  const SteadyDur rem = std::chrono::duration_cast<SteadyDur>(diff);
  if (rem >= max_rem) return SteadyTp::max();
  return steady_now + rem;
}

// Converts any other std::chrono deadline (custom clocks, floating-point or
// arbitrary ratio durations) to an absolute steady_clock deadline, saturating
// at steady_clock::time_point::max() (= "no deadline") instead of overflowing.
// Uses `long double` seconds directly — never instantiating ratio_divide
// against SteadyDur::period — and checks NaN and the upper bound before
// casting to SteadyDur.
template <typename Clock, typename Duration>
std::chrono::steady_clock::time_point ToSteadyDeadline(
    const std::chrono::time_point<Clock, Duration>& deadline) {
  using SteadyTp = std::chrono::steady_clock::time_point;
  using SteadyDur = std::chrono::steady_clock::duration;
  if (deadline == std::chrono::time_point<Clock, Duration>::max()) return SteadyTp::max();
  const auto now = Clock::now();
  const auto steady_now = std::chrono::steady_clock::now();
  const SteadyTp safe_max = SteadyTp::max() - std::chrono::seconds(1024);
  const SteadyDur max_rem = safe_max - steady_now;
  const long double max_rem_ld = std::chrono::duration<long double>(max_rem).count();
  long double rem_ld = 0.0L;
  if constexpr (std::is_same<Duration, typename Clock::duration>::value &&
                std::is_integral<typename Duration::rep>::value) {
    // Subtract integral ticks before scaling to `long double` seconds so
    // distinct near-INT64_MAX ticks (e.g. 600 ms ticks at INT64_MAX - 6) do
    // not round to the same floating-point timestamp.
    if (deadline <= now) return steady_now;
    const Duration now_d = now.time_since_epoch();
    const Duration dl_d = deadline.time_since_epoch();
    if (now_d < Duration::zero() && dl_d > Duration::max() + now_d) {
      rem_ld = std::chrono::duration<long double>(dl_d).count() -
               std::chrono::duration<long double>(now_d).count();
    } else {
      rem_ld = std::chrono::duration<long double>(deadline - now).count();
    }
  } else {
    rem_ld = std::chrono::duration<long double>(deadline.time_since_epoch()).count() -
             std::chrono::duration<long double>(now.time_since_epoch()).count();
  }
  if (std::isnan(rem_ld) || rem_ld <= 0.0L) return steady_now;
  if (rem_ld >= max_rem_ld) return SteadyTp::max();
  const SteadyDur rem =
      std::chrono::duration_cast<SteadyDur>(std::chrono::duration<long double>(rem_ld));
  if (rem <= SteadyDur::zero()) return steady_now;
  if (rem >= max_rem) return SteadyTp::max();
  return steady_now + rem;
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

  // Internal fast downcast avoiding RTTI dynamic_cast on the per-RPC hot path.
  virtual Channel* egrpc_as_channel() { return nullptr; }

 private:
  virtual bool WaitForStateChangeImpl(grpc_connectivity_state last_observed,
                                      std::chrono::steady_clock::time_point deadline) = 0;
};

}  // namespace grpc
