#include "base/clock.hpp"

#include <gtest/gtest.h>

#include "support/manual_clock.hpp"

namespace rivet {
namespace {

using namespace std::chrono_literals;

TEST(Deadline, ExpiresWhenManualClockPassesIt) {
    test::ManualClock clock;
    const Deadline d = Deadline::after(100ms, clock);
    EXPECT_FALSE(d.expired(clock));
    EXPECT_EQ(d.remaining(clock), 100ms);
    clock.advance(99ms);
    EXPECT_FALSE(d.expired(clock));
    clock.advance(1ms);
    EXPECT_TRUE(d.expired(clock));
    EXPECT_EQ(d.remaining(clock), 0ns);
}

TEST(Deadline, NonPositiveTimeoutIsAlreadyExpired) {
    test::ManualClock clock;
    EXPECT_TRUE(Deadline::after(0ms, clock).expired(clock));
    EXPECT_TRUE(Deadline::after(-5ms, clock).expired(clock));
}

TEST(Deadline, HugeTimeoutSaturatesToNever) {
    test::ManualClock clock;
    const Deadline d = Deadline::after(std::chrono::nanoseconds::max(), clock);
    EXPECT_TRUE(d.is_never());
    clock.advance(std::chrono::hours(24 * 365));
    EXPECT_FALSE(d.expired(clock));
    EXPECT_EQ(d.remaining(clock), std::chrono::nanoseconds::max());
}

TEST(Deadline, EarliestPicksTheSoonerDeadline) {
    test::ManualClock clock;
    const Deadline a = Deadline::after(5s, clock);
    const Deadline b = Deadline::after(2s, clock);
    EXPECT_EQ(a.earliest(b), b);
    EXPECT_EQ(b.earliest(Deadline::never()), b);
    EXPECT_EQ(Deadline::never().earliest(a), a);
}

TEST(ManualClock, WallTimeAdvancesWithMonotonicTime) {
    test::ManualClock clock(1'000);
    clock.advance(1500ms);
    EXPECT_EQ(clock.wall_time_ms(), 2'500);
}

TEST(SystemClock, IsMonotonic) {
    const MonoTime a = system_clock().now();
    const MonoTime b = system_clock().now();
    EXPECT_LE(a, b);
    EXPECT_GT(system_clock().wall_time_ms(), 1'600'000'000'000);
}

}  // namespace
}  // namespace rivet
