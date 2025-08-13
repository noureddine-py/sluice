#pragma once

#include <atomic>
#include <chrono>

#include "base/clock.hpp"

namespace rivet::test {

// A clock that moves only when a test advances it. Thread-safe so that
// components with background workers can read it while the test advances it.
class ManualClock final : public Clock {
  public:
    explicit ManualClock(std::int64_t wall_start_ms = 1'700'000'000'000);

    [[nodiscard]] MonoTime now() const noexcept override;
    [[nodiscard]] std::int64_t wall_time_ms() const noexcept override;

    void advance(std::chrono::nanoseconds delta) noexcept;

  private:
    std::atomic<std::int64_t> elapsed_ns_{0};
    std::int64_t wall_start_ms_;
};

}  // namespace rivet::test
