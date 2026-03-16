#include "histogram.hpp"

#include <cmath>
#include <random>

#include <gtest/gtest.h>

namespace rivet::bench {
namespace {

TEST(HistogramTest, SmallValuesAreExact) {
    for (std::uint64_t v = 0; v < 256; ++v) {
        EXPECT_EQ(Histogram::bounds(Histogram::index_of(v)), std::make_pair(v, v));
    }
}

TEST(HistogramTest, EveryBucketHoldsItsValuesWithinOnePart128) {
    std::mt19937_64 rng(42);
    for (int i = 0; i < 200'000; ++i) {
        const std::uint64_t v = rng() >> (rng() % 64);
        const std::size_t idx = Histogram::index_of(v);
        ASSERT_LT(idx, Histogram::kBuckets);
        const auto [low, high] = Histogram::bounds(idx);
        ASSERT_LE(low, v);
        ASSERT_GE(high, v);
        ASSERT_LE(static_cast<double>(high - low), static_cast<double>(low) / 128.0 + 1.0) << v;
    }
    EXPECT_EQ(Histogram::index_of(~std::uint64_t{0}), Histogram::kBuckets - 1);
    EXPECT_EQ(Histogram::bounds(Histogram::kBuckets - 1).second, ~std::uint64_t{0});
}

TEST(HistogramTest, PercentilesOfAKnownDistribution) {
    Histogram h;
    for (std::uint64_t v = 1; v <= 100'000; ++v) {
        h.record(v * 1'000);  // 1 us .. 100 ms, uniform
    }
    EXPECT_EQ(h.count(), 100'000U);
    EXPECT_EQ(h.min(), 1'000U);
    EXPECT_EQ(h.max(), 100'000'000U);
    for (const double q : {50.0, 90.0, 99.0, 99.9}) {
        const double exact = q / 100.0 * 100'000 * 1'000;
        const auto got = static_cast<double>(h.percentile(q));
        EXPECT_GE(got, exact) << q << ": never below the true value";
        EXPECT_LE(got, exact * (1.0 + 1.0 / 128.0) + 1) << q;
    }
    EXPECT_NEAR(h.mean(), 50'000.5 * 1'000, 1.0);
    EXPECT_EQ(h.percentile(100), h.max());
}

TEST(HistogramTest, PercentilesNeedEnoughSamples) {
    Histogram h;
    for (int i = 0; i < 999; ++i) {
        h.record(10);
    }
    EXPECT_TRUE(h.supported_percentile(90).has_value());
    EXPECT_FALSE(h.supported_percentile(99).has_value()) << "1,000 samples needed for p99";
    h.record(10);
    EXPECT_TRUE(h.supported_percentile(99).has_value());
    EXPECT_FALSE(h.supported_percentile(99.9).has_value());
}

TEST(HistogramTest, MergingEqualsRecordingEverything) {
    Histogram a;
    Histogram b;
    Histogram all;
    for (std::uint64_t v = 0; v < 10'000; ++v) {
        (v % 2 == 0 ? a : b).record(v * 37);
        all.record(v * 37);
    }
    a.merge(b);
    EXPECT_EQ(a.count(), all.count());
    EXPECT_EQ(a.min(), all.min());
    EXPECT_EQ(a.max(), all.max());
    EXPECT_EQ(a.percentile(99), all.percentile(99));
    EXPECT_EQ(a.buckets().size(), all.buckets().size());
}

}  // namespace
}  // namespace rivet::bench
