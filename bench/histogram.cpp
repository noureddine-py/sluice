#include "histogram.hpp"

#include <algorithm>
#include <bit>
#include <cmath>

namespace rivet::bench {

std::size_t Histogram::index_of(std::uint64_t value) noexcept {
    // std::size_t and std::uint64_t are the same type on every supported target.
    static_assert(sizeof(std::size_t) == sizeof(std::uint64_t));
    if (value < 256) {
        return value;
    }
    const int magnitude = std::bit_width(value) - 1;                   // >= 8
    const std::size_t offset = value >> (magnitude - kSubBucketBits);  // 128..255
    return 256 + static_cast<std::size_t>(magnitude - 8) * 128 + (offset - 128);
}

std::pair<std::uint64_t, std::uint64_t> Histogram::bounds(std::size_t index) noexcept {
    if (index < 256) {
        return {index, index};
    }
    const std::size_t rel = index - 256;
    const int magnitude = 8 + static_cast<int>(rel / 128);
    const std::uint64_t offset = 128 + rel % 128;
    const int shift = magnitude - kSubBucketBits;
    const std::uint64_t low = offset << shift;
    // The top bucket's upper bound is the largest uint64.
    const std::uint64_t high =
        offset == 255 && magnitude == 63 ? ~std::uint64_t{0} : ((offset + 1) << shift) - 1;
    return {low, high};
}

void Histogram::record(std::uint64_t value) noexcept {
    ++counts_[index_of(value)];
    min_ = count_ == 0 ? value : std::min(min_, value);
    max_ = std::max(max_, value);
    sum_ += static_cast<long double>(value);
    ++count_;
}

void Histogram::merge(const Histogram& other) noexcept {
    if (other.count_ == 0) {
        return;
    }
    for (std::size_t i = 0; i < kBuckets; ++i) {
        counts_[i] += other.counts_[i];
    }
    min_ = count_ == 0 ? other.min_ : std::min(min_, other.min_);
    max_ = std::max(max_, other.max_);
    sum_ += other.sum_;
    count_ += other.count_;
}

double Histogram::mean() const noexcept {
    return count_ == 0 ? 0.0 : static_cast<double>(sum_ / static_cast<long double>(count_));
}

std::uint64_t Histogram::percentile(double q) const noexcept {
    if (count_ == 0) {
        return 0;
    }
    const auto rank = std::max<std::uint64_t>(
        1, static_cast<std::uint64_t>(std::ceil(q / 100.0 * static_cast<double>(count_))));
    std::uint64_t seen = 0;
    for (std::size_t i = 0; i < kBuckets; ++i) {
        seen += counts_[i];
        if (seen >= rank) {
            return std::min(bounds(i).second, max_);
        }
    }
    return max_;
}

std::optional<std::uint64_t> Histogram::supported_percentile(double q) const noexcept {
    const double needed = q >= 100.0 ? 1.0 : 10.0 / (1.0 - q / 100.0);
    if (static_cast<double>(count_) + 1e-9 < needed) {
        return std::nullopt;
    }
    return percentile(q);
}

std::vector<Histogram::Bucket> Histogram::buckets() const {
    std::vector<Bucket> out;
    for (std::size_t i = 0; i < kBuckets; ++i) {
        if (counts_[i] != 0) {
            const auto [low, high] = bounds(i);
            out.push_back({low, high, counts_[i]});
        }
    }
    return out;
}

}  // namespace rivet::bench
