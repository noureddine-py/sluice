#include "client/backoff.hpp"

#include <algorithm>

namespace rivet::client {

std::chrono::milliseconds Backoff::ceiling(std::uint32_t failures) const noexcept {
    if (failures == 0) {
        return std::chrono::milliseconds::zero();
    }
    // Doubling stops as soon as the cap is reached, so the product never
    // overflows whatever the failure count.
    std::chrono::milliseconds value = initial_;
    for (std::uint32_t i = 1; i < failures && value < max_; ++i) {
        value = value > max_ / 2 ? max_ : value * 2;
    }
    return std::min(value, max_);
}

std::chrono::milliseconds Backoff::delay(std::uint32_t failures,
                                         std::uint64_t random) const noexcept {
    const std::chrono::milliseconds top = ceiling(failures);
    if (top <= std::chrono::milliseconds::zero()) {
        return top;
    }
    const auto span = static_cast<std::uint64_t>(top.count() - top.count() / 2);
    const auto offset = static_cast<std::chrono::milliseconds::rep>(random % (span + 1));
    return std::chrono::milliseconds(top.count() / 2 + offset);
}

}  // namespace rivet::client
