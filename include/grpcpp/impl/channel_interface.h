// egrpc grpcpp shim — grpc::ChannelInterface (design §4.5): the opaque base
// the generated stubs hold their channel through, plus upstream's
// connectivity API (GetState / WaitForStateChange / WaitForConnected). The
// only implementation is grpc::Channel; the shim entry points
// (BlockingUnaryCall & friends) downcast to it.
#pragma once

#include <grpc/impl/connectivity_state.h>

#include <chrono>
#include <ratio>
#include <type_traits>

namespace grpc {

namespace internal {

// Direct fast-path for native steady_clock::time_point: zero extra clock reads,
// zero rounding, zero overflow.
inline std::chrono::steady_clock::time_point ToSteadyDeadline(
    std::chrono::steady_clock::time_point deadline) {
  return deadline;
}

// Converts any std::chrono deadline (upstream accepts
// std::chrono::system_clock::time_point, the type ClientContext::set_deadline
// takes; egrpc also accepts steady_clock and other chrono clocks/durations) to
// an absolute steady_clock deadline, saturating at
// steady_clock::time_point::max() (= "no deadline") instead of overflowing.
template <typename Clock, typename Duration>
std::chrono::steady_clock::time_point ToSteadyDeadline(
    const std::chrono::time_point<Clock, Duration>& deadline) {
  using SteadyTp = std::chrono::steady_clock::time_point;
  using SteadyDur = std::chrono::steady_clock::duration;
  using ClockDur = typename Clock::duration;
  if (deadline == std::chrono::time_point<Clock, Duration>::max()) return SteadyTp::max();
  const auto now = Clock::now();
  const auto steady_now = std::chrono::steady_clock::now();
  // Coarse range check in double seconds first to avoid signed overflow when
  // subtracting far-apart or differently-typed durations. Leave a 1024 s guard
  // band below SteadyTp::max() so float rounding can never push the addition
  // past INT64_MAX.
  const double remaining_s = std::chrono::duration<double>(deadline.time_since_epoch()).count() -
                             std::chrono::duration<double>(now.time_since_epoch()).count();
  const double max_rem_s = std::chrono::duration<double>(SteadyTp::max() - steady_now).count();
  if (remaining_s >= max_rem_s - 1024.0) {
    return SteadyTp::max();
  }
  if (remaining_s <= -1.0) return steady_now;
  if (remaining_s < 1e6) {
    // Near deadline: compute exact integer remaining duration without widening
    // an extreme absolute operand into a finer duration (which could overflow
    // e.g. seconds -> nanoseconds near ClockDur::max()).
    SteadyDur rem_steady;
    if constexpr (std::is_same<Duration, ClockDur>::value) {
      if (deadline <= now) return steady_now;
      rem_steady = std::chrono::duration_cast<SteadyDur>(deadline - now);
    } else if constexpr (std::ratio_greater_equal<typename Duration::period,
                                                  typename ClockDur::period>::value) {
      // Duration is coarser than (or equal in period to) Clock::duration:
      // truncate `now` toward zero in Duration (so |now_trunc| <= |now|,
      // guaranteed representable in ClockDur even at ClockDur::min()/max()).
      const auto now_trunc = std::chrono::time_point_cast<Duration>(now);
      const auto whole_units = deadline - now_trunc;
      const ClockDur sub_unit = now - std::chrono::time_point<Clock, ClockDur>(now_trunc);
      const SteadyDur whole_steady = std::chrono::duration_cast<SteadyDur>(whole_units);
      const SteadyDur sub_steady = std::chrono::duration_cast<SteadyDur>(sub_unit);
      if (whole_steady <= sub_steady) return steady_now;
      rem_steady = whole_steady - sub_steady;
    } else {
      // Duration is finer than Clock::duration: truncate `deadline` toward zero
      // in ClockDur (|dl_trunc| <= |deadline|, guaranteed representable in
      // Duration), then add the signed sub-tick remainder.
      const auto dl_trunc = std::chrono::time_point_cast<ClockDur>(deadline);
      const auto whole_ticks = dl_trunc - now;
      const Duration sub_tick = deadline - std::chrono::time_point<Clock, Duration>(dl_trunc);
      const SteadyDur whole_steady = std::chrono::duration_cast<SteadyDur>(whole_ticks);
      const SteadyDur sub_steady = std::chrono::duration_cast<SteadyDur>(sub_tick);
      rem_steady = whole_steady + sub_steady;
      if (rem_steady <= SteadyDur::zero()) return steady_now;
    }
    if (rem_steady >= SteadyTp::max() - steady_now) return SteadyTp::max();
    return steady_now + rem_steady;
  }
  const auto rem_far =
      std::chrono::duration_cast<SteadyDur>(std::chrono::duration<double>(remaining_s));
  if (rem_far >= SteadyTp::max() - steady_now) return SteadyTp::max();
  return steady_now + rem_far;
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
