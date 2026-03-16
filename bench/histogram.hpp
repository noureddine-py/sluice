#pragma once

// A log-linear latency histogram (the HDR histogram layout, fixed precision).
//
// Values (nanoseconds) below 256 are counted exactly. Above that, each power
// of two [2^m, 2^(m+1)) is split into 128 equal sub-buckets, so a recorded
// value is known to within 1/128 (0.8 %) of itself, from 256 ns to the full
// 64-bit range, in a fixed 7,424 counters (58 KiB). Recording is O(1) and
// allocation-free; histograms of different threads merge by adding counters.
//
// Percentiles report the upper bound of the bucket holding the requested rank
// (never below the true value, at most 0.8 % above it), clamped to the exact
// maximum. docs/benchmarks/methodology.md explains why this is used instead of
// keeping every sample, and which percentiles a sample count can support.

#include <array>
#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

namespace rivet::bench {

class Histogram {
  public:
    static constexpr int kSubBucketBits = 7;
    static constexpr std::size_t kBuckets = 256 + (64 - 8) * 128;

    void record(std::uint64_t value) noexcept;
    void merge(const Histogram& other) noexcept;

    [[nodiscard]] std::uint64_t count() const noexcept { return count_; }
    [[nodiscard]] std::uint64_t min() const noexcept { return count_ == 0 ? 0 : min_; }
    [[nodiscard]] std::uint64_t max() const noexcept { return max_; }
    [[nodiscard]] double mean() const noexcept;

    // The value at percentile `q` (0 < q <= 100); 0 when empty.
    [[nodiscard]] std::uint64_t percentile(double q) const noexcept;

    // The percentile if the sample count supports it: a percentile q is
    // reported only with at least 10 / (1 - q/100) samples, i.e. when at least
    // ten samples lie at or above it (p50: 20, p90: 100, p99: 1,000,
    // p99.9: 10,000). Otherwise nullopt.
    [[nodiscard]] std::optional<std::uint64_t> supported_percentile(double q) const noexcept;

    // (low, high, count) of every non-empty bucket, for the raw output.
    struct Bucket {
        std::uint64_t low;
        std::uint64_t high;
        std::uint64_t count;
    };
    [[nodiscard]] std::vector<Bucket> buckets() const;

    // Bucket index and bounds; exposed for tests.
    [[nodiscard]] static std::size_t index_of(std::uint64_t value) noexcept;
    [[nodiscard]] static std::pair<std::uint64_t, std::uint64_t> bounds(std::size_t index) noexcept;

  private:
    std::array<std::uint64_t, kBuckets> counts_{};
    std::uint64_t count_ = 0;
    std::uint64_t min_ = 0;
    std::uint64_t max_ = 0;
    long double sum_ = 0;
};

}  // namespace rivet::bench
