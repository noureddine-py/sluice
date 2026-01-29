#include "server/quotas.hpp"

#include <chrono>

#include <gtest/gtest.h>

#include "support/manual_clock.hpp"

namespace rivet::server {
namespace {

using namespace std::chrono_literals;

constexpr std::uint64_t KiB = 1024;

QuotaConfig rate(std::uint64_t per_second, std::uint64_t burst, std::chrono::milliseconds delay) {
    return {.publish_bytes_per_second = per_second,
            .publish_burst_bytes = burst,
            .max_publish_delay = delay,
            .max_connections_per_principal = 0};
}

TEST(QuotaManager, WithoutARateEveryPublishIsImmediate) {
    test::ManualClock clock;
    QuotaManager quotas(QuotaConfig{}, clock);
    for (int i = 0; i < 100; ++i) {
        EXPECT_EQ(quotas.admit_publish("p", 64U << 20U).value(), 0ns);
    }
}

TEST(QuotaManager, TheBurstIsImmediateThenPublishesWaitForTheRate) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 2s), clock);
    EXPECT_EQ(quotas.admit_publish("p", 100 * KiB).value(), 0ns);
    // Empty bucket: 50 KiB at 100 KiB/s takes half a second.
    EXPECT_EQ(quotas.admit_publish("p", 50 * KiB).value(), 500ms);
    // The next 50 KiB queues behind it.
    EXPECT_EQ(quotas.admit_publish("p", 50 * KiB).value(), 1s);
    // Time refills the bucket.
    clock.advance(2s);
    EXPECT_EQ(quotas.admit_publish("p", 50 * KiB).value(), 0ns);
}

TEST(QuotaManager, AWaitBeyondTheBoundIsThrottledAndNotCharged) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 500ms), clock);
    EXPECT_EQ(quotas.admit_publish("p", 100 * KiB).value(), 0ns);
    const Result<std::chrono::nanoseconds> refused = quotas.admit_publish("p", 80 * KiB);
    EXPECT_EQ(refused.code(), ErrorCode::throttled);
    // The refusal took nothing from the bucket.
    EXPECT_EQ(quotas.admit_publish("p", 40 * KiB).value(), 400ms);
}

TEST(QuotaManager, BucketsArePerPrincipal) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 0ms), clock);
    EXPECT_EQ(quotas.admit_publish("a", 100 * KiB).value(), 0ns);
    EXPECT_EQ(quotas.admit_publish("a", 1).code(), ErrorCode::throttled);
    EXPECT_EQ(quotas.admit_publish("b", 100 * KiB).value(), 0ns);
}

TEST(QuotaManager, ABatchLargerThanTheBurstWaitsForAFullBucket) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 2s), clock);
    EXPECT_EQ(quotas.admit_publish("p", 300 * KiB).value(), 0ns);  // full bucket
    // 200 KiB in debt, so a full bucket is 3 s away.
    EXPECT_EQ(quotas.admit_publish("p", 300 * KiB).code(), ErrorCode::throttled);
    clock.advance(3s);
    EXPECT_EQ(quotas.admit_publish("p", 300 * KiB).value(), 0ns);
}

TEST(QuotaManager, ConnectionsArePerPrincipalAndReleased) {
    test::ManualClock clock;
    QuotaConfig config;
    config.max_connections_per_principal = 2;
    QuotaManager quotas(config, clock);
    EXPECT_TRUE(quotas.add_connection("a"));
    EXPECT_TRUE(quotas.add_connection("a"));
    EXPECT_FALSE(quotas.add_connection("a"));
    EXPECT_TRUE(quotas.add_connection("b"));
    quotas.remove_connection("a");
    EXPECT_TRUE(quotas.add_connection("a"));
}

}  // namespace
}  // namespace rivet::server
