#include "support/manual_clock.hpp"

namespace rivet::test {

ManualClock::ManualClock(std::int64_t wall_start_ms) : wall_start_ms_(wall_start_ms) {}

MonoTime ManualClock::now() const noexcept {
    // Start well away from the epoch so that subtracting small durations from
    // now() in the code under test can never underflow.
    return MonoTime(std::chrono::hours(24))
           + std::chrono::nanoseconds(elapsed_ns_.load(std::memory_order_acquire));
}

std::int64_t ManualClock::wall_time_ms() const noexcept {
    return wall_start_ms_ + elapsed_ns_.load(std::memory_order_acquire) / 1'000'000;
}

void ManualClock::advance(std::chrono::nanoseconds delta) noexcept {
    elapsed_ns_.fetch_add(delta.count(), std::memory_order_acq_rel);
}

}  // namespace rivet::test
