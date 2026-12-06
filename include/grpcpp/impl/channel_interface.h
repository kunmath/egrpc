// egrpc grpcpp shim — grpc::ChannelInterface (design §4.5): the opaque base
// the generated stubs hold their channel through, plus upstream's
// connectivity API (GetState / WaitForStateChange / WaitForConnected). The
// only implementation is grpc::Channel; the shim entry points
// (BlockingUnaryCall & friends) downcast to it.
#pragma once

#include <grpc/impl/connectivity_state.h>

#include <chrono>
#include <cmath>
#include <ratio>
#include <type_traits>

namespace grpc {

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
  const SteadyTp safe_max = SteadyTp::max() - std::chrono::seconds(1024);
  // Coarse range check in double seconds first to avoid signed overflow when
  // subtracting far-apart or differently-typed durations. Leave a 1024 s guard
  // band below SteadyTp::max() so neither float rounding nor downstream
  // EventThread::AddTimer arithmetic can overflow INT64_MAX.
  const double remaining_s = std::chrono::duration<double>(deadline.time_since_epoch()).count() -
                             std::chrono::duration<double>(now.time_since_epoch()).count();
  if (std::isnan(remaining_s)) return steady_now;
  const double max_rem_s = std::chrono::duration<double>(safe_max - steady_now).count();
  if (remaining_s >= max_rem_s) {
    return SteadyTp::max();
  }
  if (remaining_s <= -1.0) return steady_now;
  auto clamp_add = [&](SteadyDur rem) -> SteadyTp {
    if (rem <= SteadyDur::zero()) return steady_now;
    if (rem >= safe_max - steady_now) return SteadyTp::max();
    return steady_now + rem;
  };
  auto wide_diff = [&]() -> SteadyDur {
    const long double rem_ld =
        std::chrono::duration<long double>(deadline.time_since_epoch()).count() -
        std::chrono::duration<long double>(now.time_since_epoch()).count();
    if (std::isnan(rem_ld) || rem_ld <= 0.0L) return SteadyDur::zero();
    return std::chrono::duration_cast<SteadyDur>(std::chrono::duration<long double>(rem_ld));
  };
  if (remaining_s < 1e6) {
    constexpr bool kBothIntegral = std::is_integral<typename Duration::rep>::value &&
                                   std::is_integral<typename ClockDur::rep>::value;
    constexpr bool kCoarserExact =
        std::ratio_divide<typename Duration::period, typename ClockDur::period>::den == 1;
    constexpr bool kFinerExact =
        std::ratio_divide<typename ClockDur::period, typename Duration::period>::den == 1;
    // Require exact single-multiply or single-divide ratio to SteadyDur so
    // duration_cast<SteadyDur> cannot overflow an intermediate product (e.g.
    // ratio<1, 1000000001> multiplying by 10^9 before dividing by 10^9+1).
    using DurToSteady = std::ratio_divide<typename Duration::period, typename SteadyDur::period>;
    using ClockToSteady = std::ratio_divide<typename ClockDur::period, typename SteadyDur::period>;
    constexpr bool kExactToSteady = (DurToSteady::num == 1 || DurToSteady::den == 1) &&
                                    (ClockToSteady::num == 1 || ClockToSteady::den == 1);
    constexpr bool kSameWidthOrWider =
        sizeof(typename Duration::rep) >= sizeof(typename ClockDur::rep);
    if constexpr (!kBothIntegral || (!kCoarserExact && !kFinerExact) || !kExactToSteady ||
                  !kSameWidthOrWider) {
      // Floating-point durations, non-integral ratios, ratios requiring a
      // large intermediate product to reach SteadyDur, or narrower custom
      // integer reps: compute directly in long double seconds.
      return clamp_add(wide_diff());
    } else if constexpr (std::is_same<Duration, ClockDur>::value) {
      if (deadline <= now) return steady_now;
      const ClockDur now_d = now.time_since_epoch();
      const ClockDur dl_d = deadline.time_since_epoch();
      // Guard against signed overflow when now < 0 < deadline (e.g. sub-ns
      // femtosecond clocks spanning -5000 s to +5000 s).
      if (now_d < ClockDur::zero() && dl_d > ClockDur::max() + now_d) {
        return clamp_add(wide_diff());
      }
      return clamp_add(std::chrono::duration_cast<SteadyDur>(deadline - now));
    } else if constexpr (kCoarserExact) {
      // Duration is an exact integer multiple of Clock::duration: truncate
      // `now` toward zero in Duration (|now_trunc| <= |now|, guaranteed
      // representable in ClockDur even at ClockDur::min()/max()).
      const auto now_trunc = std::chrono::time_point_cast<Duration>(now);
      const Duration nt_d = now_trunc.time_since_epoch();
      const Duration dl_d = deadline.time_since_epoch();
      if ((nt_d < Duration::zero() && dl_d > Duration::max() + nt_d) ||
          (nt_d > Duration::zero() && dl_d < Duration::min() + nt_d)) {
        return clamp_add(wide_diff());
      }
      const auto whole_units = deadline - now_trunc;
      const ClockDur sub_unit = now - std::chrono::time_point_cast<ClockDur>(now_trunc);
      const SteadyDur whole_steady = std::chrono::duration_cast<SteadyDur>(whole_units);
      const SteadyDur sub_steady = std::chrono::duration_cast<SteadyDur>(sub_unit);
      if (whole_steady <= sub_steady) return steady_now;
      return clamp_add(whole_steady - sub_steady);
    } else {
      // Clock::duration is an exact integer multiple of Duration: truncate
      // `deadline` toward zero in ClockDur (|dl_trunc| <= |deadline|,
      // guaranteed representable in Duration).
      const auto dl_trunc = std::chrono::time_point_cast<ClockDur>(deadline);
      const ClockDur now_d = now.time_since_epoch();
      const ClockDur dt_d = dl_trunc.time_since_epoch();
      if ((now_d < ClockDur::zero() && dt_d > ClockDur::max() + now_d) ||
          (now_d > ClockDur::zero() && dt_d < ClockDur::min() + now_d)) {
        return clamp_add(wide_diff());
      }
      const auto whole_ticks = dl_trunc - now;
      const Duration sub_tick = deadline - std::chrono::time_point_cast<Duration>(dl_trunc);
      const SteadyDur whole_steady = std::chrono::duration_cast<SteadyDur>(whole_ticks);
      const SteadyDur sub_steady = std::chrono::duration_cast<SteadyDur>(sub_tick);
      return clamp_add(whole_steady + sub_steady);
    }
  }
  return clamp_add(
      std::chrono::duration_cast<SteadyDur>(std::chrono::duration<double>(remaining_s)));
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
