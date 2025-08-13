#pragma once

// Time sources. Elapsed time, timeouts, leases and deadlines always use the
// monotonic clock. Wall-clock time is used only for record timestamps and
// time-based retention, where a calendar time is the requirement.
//
// Components that make time-dependent decisions take a `const Clock&` so that
// tests can drive them with a manual clock instead of sleeping.

#include <chrono>
#include <cstdint>

namespace rivet {

using SteadyClock = std::chrono::steady_clock;
using MonoTime = SteadyClock::time_point;

class Clock {
  public:
    Clock() = default;
    Clock(const Clock&) = delete;
    Clock& operator=(const Clock&) = delete;
    virtual ~Clock() = default;

    [[nodiscard]] virtual MonoTime now() const noexcept = 0;
    // Milliseconds since the Unix epoch.
    [[nodiscard]] virtual std::int64_t wall_time_ms() const noexcept = 0;
};

// The process-wide real clock.
[[nodiscard]] const Clock& system_clock() noexcept;

// A point on the monotonic clock after which an operation should give up.
// Arithmetic saturates, so Deadline::after(hours::max()) is simply "never".
class Deadline {
  public:
    [[nodiscard]] static constexpr Deadline never() noexcept { return Deadline(MonoTime::max()); }
    [[nodiscard]] static constexpr Deadline at(MonoTime t) noexcept { return Deadline(t); }
    [[nodiscard]] static Deadline after(std::chrono::nanoseconds timeout,
                                        const Clock& clock = system_clock()) noexcept;

    [[nodiscard]] constexpr bool is_never() const noexcept { return when_ == MonoTime::max(); }
    [[nodiscard]] constexpr MonoTime time_point() const noexcept { return when_; }
    [[nodiscard]] bool expired(const Clock& clock = system_clock()) const noexcept;

    // Time left, clamped at zero. For a `never` deadline returns
    // nanoseconds::max().
    [[nodiscard]] std::chrono::nanoseconds remaining(
        const Clock& clock = system_clock()) const noexcept;

    [[nodiscard]] constexpr Deadline earliest(Deadline other) const noexcept {
        return when_ <= other.when_ ? *this : other;
    }

    friend constexpr bool operator==(Deadline, Deadline) noexcept = default;

  private:
    explicit constexpr Deadline(MonoTime when) noexcept : when_(when) {}

    MonoTime when_;
};

}  // namespace rivet
