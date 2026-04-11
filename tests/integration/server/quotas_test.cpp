#include "server/quotas.hpp"

#include <chrono>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "support/manual_clock.hpp"

namespace rivet::server {
namespace {

using namespace std::chrono_literals;

constexpr std::uint64_t KiB = 1024;

QuotaConfig rate(std::uint64_t per_second, std::uint64_t burst, std::chrono::milliseconds delay) {
    QuotaConfig c;
    c.publish_bytes_per_second = per_second;
    c.publish_burst_bytes = burst;
    c.max_publish_delay = delay;
    return c;
}

QuotaPolicy policy(std::string_view text) {
    Result<QuotaPolicy> parsed = QuotaPolicy::parse(text);
    EXPECT_TRUE(parsed.ok()) << parsed.error().to_string();
    return parsed.ok() ? std::move(parsed).value() : QuotaPolicy{};
}

QuotaConfig with_policy(std::string_view text, std::chrono::milliseconds max_delay = 2s) {
    QuotaConfig c;
    c.policy = policy(text);
    c.max_publish_delay = max_delay;
    c.max_fetch_delay = max_delay;
    return c;
}

TEST(QuotaManager, WithoutARateEveryPublishIsImmediate) {
    test::ManualClock clock;
    QuotaManager quotas(QuotaConfig{}, clock);
    for (int i = 0; i < 100; ++i) {
        EXPECT_EQ(quotas.admit_publish("p", "t", 64U << 20U).value(), 0ns);
    }
}

TEST(QuotaManager, TheBurstIsImmediateThenPublishesWaitForTheRate) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 2s), clock);
    EXPECT_EQ(quotas.admit_publish("p", "t", 100 * KiB).value(), 0ns);
    // Empty bucket: 50 KiB at 100 KiB/s takes half a second.
    EXPECT_EQ(quotas.admit_publish("p", "t", 50 * KiB).value(), 500ms);
    // The next 50 KiB queues behind it.
    EXPECT_EQ(quotas.admit_publish("p", "t", 50 * KiB).value(), 1s);
    // Time refills the bucket.
    clock.advance(2s);
    EXPECT_EQ(quotas.admit_publish("p", "t", 50 * KiB).value(), 0ns);
}

TEST(QuotaManager, AWaitBeyondTheBoundIsThrottledAndNotCharged) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 500ms), clock);
    EXPECT_EQ(quotas.admit_publish("p", "t", 100 * KiB).value(), 0ns);
    const Result<std::chrono::nanoseconds> refused = quotas.admit_publish("p", "t", 80 * KiB);
    EXPECT_EQ(refused.code(), ErrorCode::throttled);
    // The refusal took nothing from the bucket.
    EXPECT_EQ(quotas.admit_publish("p", "t", 40 * KiB).value(), 400ms);
}

TEST(QuotaManager, BucketsArePerPrincipal) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 0ms), clock);
    EXPECT_EQ(quotas.admit_publish("a", "t", 100 * KiB).value(), 0ns);
    EXPECT_EQ(quotas.admit_publish("a", "t", 1).code(), ErrorCode::throttled);
    EXPECT_EQ(quotas.admit_publish("b", "t", 100 * KiB).value(), 0ns);
}

TEST(QuotaManager, ABatchLargerThanTheBurstWaitsForAFullBucket) {
    test::ManualClock clock;
    QuotaManager quotas(rate(100 * KiB, 100 * KiB, 2s), clock);
    EXPECT_EQ(quotas.admit_publish("p", "t", 300 * KiB).value(), 0ns);  // full bucket
    // 200 KiB in debt, so a full bucket is 3 s away.
    EXPECT_EQ(quotas.admit_publish("p", "t", 300 * KiB).code(), ErrorCode::throttled);
    clock.advance(3s);
    EXPECT_EQ(quotas.admit_publish("p", "t", 300 * KiB).value(), 0ns);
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

TEST(QuotaManager, ATopicRuleLimitsEveryPrincipalTogether) {
    test::ManualClock clock;
    QuotaManager quotas(with_policy("topic orders publish 100KiB\n"), clock);
    EXPECT_EQ(quotas.admit_publish("a", "orders", 100 * KiB).value(), 0ns);
    // Another principal shares the topic's bucket...
    EXPECT_EQ(quotas.admit_publish("b", "orders", 50 * KiB).value(), 500ms);
    // ...but not other topics, which no rule names.
    EXPECT_EQ(quotas.admit_publish("b", "audit", 64U << 20U).value(), 0ns);
}

TEST(QuotaManager, APrefixRuleGivesEachTopicItsOwnBucket) {
    test::ManualClock clock;
    QuotaManager quotas(with_policy("topic telemetry-* publish 100KiB\n", 0ms), clock);
    EXPECT_EQ(quotas.admit_publish("p", "telemetry-a", 100 * KiB).value(), 0ns);
    EXPECT_EQ(quotas.admit_publish("p", "telemetry-a", 1).code(), ErrorCode::throttled);
    EXPECT_EQ(quotas.admit_publish("p", "telemetry-b", 100 * KiB).value(), 0ns);
}

TEST(QuotaManager, TheLongerWaitDecidesAndARefusalNamesItsQuota) {
    test::ManualClock clock;
    QuotaConfig config = with_policy("topic orders publish 100KiB\n", 500ms);
    config.publish_bytes_per_second = 1U << 20U;  // every principal: 1 MiB/s
    config.publish_burst_bytes = 1U << 20U;
    QuotaManager quotas(config, clock);
    EXPECT_EQ(quotas.admit_publish("p", "orders", 100 * KiB).value(), 0ns);
    // The principal has 924 KiB left; the topic needs 750 ms for 75 KiB.
    const Result<std::chrono::nanoseconds> refused = quotas.admit_publish("p", "orders", 75 * KiB);
    ASSERT_EQ(refused.code(), ErrorCode::throttled);
    EXPECT_EQ(refused.error().message(),
              "topic orders is over its publish quota of 102400 bytes/s; retry in 750 ms");
    // Charged to neither: all of the principal's 924 KiB is still there.
    EXPECT_EQ(quotas.admit_publish("p", "audit", 924 * KiB).value(), 0ns);
    const Result<std::chrono::nanoseconds> principal =
        quotas.admit_publish("p", "audit", 768 * KiB);
    ASSERT_EQ(principal.code(), ErrorCode::throttled);
    EXPECT_EQ(principal.error().message(),
              "principal p is over its publish quota of 1048576 bytes/s; retry in 750 ms");
    const QuotaStats stats = quotas.stats();
    EXPECT_EQ(stats.publishes_throttled_by_topic, 1U);
    EXPECT_EQ(stats.publishes_throttled_by_principal, 1U);
}

TEST(QuotaManager, APrincipalRuleReplacesTheDefault) {
    test::ManualClock clock;
    QuotaConfig config = with_policy("principal analytics publish 10KiB\n", 0ms);
    config.publish_bytes_per_second = 100 * KiB;
    config.publish_burst_bytes = 100 * KiB;
    QuotaManager quotas(config, clock);
    EXPECT_EQ(quotas.admit_publish("analytics", "t", 10 * KiB).value(), 0ns);
    EXPECT_EQ(quotas.admit_publish("analytics", "t", 1).code(), ErrorCode::throttled);
    EXPECT_EQ(quotas.admit_publish("orders_service", "t", 100 * KiB).value(), 0ns);
}

TEST(QuotaManager, AFetchWithoutALimitIsUntouched) {
    test::ManualClock clock;
    QuotaManager quotas(with_policy("topic orders publish 1KiB\n"), clock);
    const FetchAdmission admission = quotas.admit_fetch("p", "orders", 1U << 20U);
    EXPECT_EQ(admission.delay, 0ns);
    EXPECT_FALSE(admission.max_bytes.has_value());
}

TEST(QuotaManager, AFetchIsCutToTheBucketThenWaitsOutItsDebt) {
    test::ManualClock clock;
    QuotaManager quotas(with_policy("topic orders fetch 100KiB\n", 1s), clock);
    FetchAdmission admission = quotas.admit_fetch("p", "orders", 1U << 20U);
    EXPECT_EQ(admission.delay, 0ns);
    EXPECT_EQ(admission.max_bytes, 100 * KiB) << "the budget is cut to the full bucket";
    // The first batch was larger than the budget: 300 KiB sent, 200 KiB owed.
    quotas.charge_fetch("p", "orders", 300 * KiB);
    admission = quotas.admit_fetch("p", "orders", 1U << 20U);
    EXPECT_EQ(admission.delay, 1s) << "2 s of debt, but a fetch waits at most max_fetch_delay";
    EXPECT_EQ(admission.max_bytes, 1U) << "still in debt after the wait: the first batch only";
    clock.advance(3s);
    admission = quotas.admit_fetch("p", "orders", 64 * KiB);
    EXPECT_EQ(admission.delay, 0ns);
    EXPECT_EQ(admission.max_bytes, 64 * KiB) << "never more than the client asked for";
    const QuotaStats stats = quotas.stats();
    EXPECT_EQ(stats.fetches_delayed, 1U);
    EXPECT_EQ(stats.fetches_cut, 2U);
    EXPECT_EQ(stats.fetch_delay, 1s);
}

TEST(QuotaManager, AFetchChargesThePrincipalAndTheTopic) {
    test::ManualClock clock;
    QuotaConfig config = with_policy("topic orders fetch 100KiB\n", 1s);
    config.fetch_bytes_per_second = 50 * KiB;
    config.fetch_burst_bytes = 50 * KiB;
    QuotaManager quotas(config, clock);
    // The smaller bucket sets the budget.
    EXPECT_EQ(quotas.admit_fetch("p", "orders", 1U << 20U).max_bytes, 50 * KiB);
    quotas.charge_fetch("p", "orders", 50 * KiB);
    // The principal's bucket is empty, the topic's half full.
    EXPECT_EQ(quotas.admit_fetch("p", "orders", 1U << 20U).max_bytes, 1U);
    EXPECT_EQ(quotas.admit_fetch("q", "orders", 1U << 20U).max_bytes, 50 * KiB);
}

TEST(QuotaManager, ANewPolicyKeepsTokensCappedAtItsBurst) {
    test::ManualClock clock;
    QuotaManager quotas(with_policy("topic orders publish 100KiB\n", 0ms), clock);
    EXPECT_EQ(quotas.admit_publish("p", "orders", 60 * KiB).value(), 0ns);  // 40 KiB left
    quotas.replace_policy(policy("topic orders publish 10KiB burst 20KiB\n"));
    EXPECT_EQ(quotas.stats().policy_rules, 1U);
    EXPECT_EQ(quotas.admit_publish("p", "orders", 20 * KiB).value(), 0ns);
    EXPECT_EQ(quotas.admit_publish("p", "orders", 1).code(), ErrorCode::throttled)
        << "the 40 KiB left were capped at the new 20 KiB burst";
    // A rule removed stops being charged.
    quotas.replace_policy(QuotaPolicy{});
    EXPECT_EQ(quotas.admit_publish("p", "orders", 64U << 20U).value(), 0ns);
}

TEST(QuotaManager, FullBucketsAreDropped) {
    test::ManualClock clock;
    QuotaManager quotas(with_policy("topic * publish 1KiB\n"), clock);
    for (int i = 0; i < 1500; ++i) {
        ASSERT_EQ(quotas.admit_publish("p", "t" + std::to_string(i), 1).value(), 0ns);
    }
    // Nothing was full when the sweep at 1024 buckets ran, so all are kept,
    // and the next sweep waits for 2048.
    EXPECT_EQ(quotas.stats().buckets, 1500U);
    clock.advance(1s);  // every bucket is full again
    for (int i = 0; i < 600; ++i) {
        ASSERT_EQ(quotas.admit_publish("p", "u" + std::to_string(i), 1).value(), 0ns);
    }
    // The sweep at 2048 dropped the 1500 full buckets; the new ones are in use.
    EXPECT_EQ(quotas.stats().buckets, 600U);
}

}  // namespace
}  // namespace rivet::server
