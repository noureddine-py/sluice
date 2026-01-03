#pragma once

// Delays between connection attempts: exponential growth from `initial`,
// doubling per consecutive failure up to `max`, each delay drawn uniformly
// from the upper half of its ceiling. The jitter spreads the reconnections
// of many clients after a server restart; the floor of half the ceiling keeps
// a client from retrying in a tight loop.

#include <chrono>
#include <cstdint>
#include <random>

namespace rivet::client {

class Backoff {
  public:
    // Preconditions (checked by Core::validate): 0 < initial <= max.
    Backoff(std::chrono::milliseconds initial, std::chrono::milliseconds max) noexcept
        : initial_(initial), max_(max) {}

    // min(max, initial * 2^(failures - 1)); zero when nothing has failed yet.
    [[nodiscard]] std::chrono::milliseconds ceiling(std::uint32_t failures) const noexcept;

    // A delay in [ceiling / 2, ceiling] chosen by `random`, a uniformly
    // distributed 64-bit value. Deterministic, for tests.
    [[nodiscard]] std::chrono::milliseconds delay(std::uint32_t failures,
                                                  std::uint64_t random) const noexcept;

    // delay() with a value drawn from `rng`.
    [[nodiscard]] std::chrono::milliseconds next(std::uint32_t failures,
                                                 std::mt19937_64& rng) const {
        return delay(failures, rng());
    }

  private:
    std::chrono::milliseconds initial_;
    std::chrono::milliseconds max_;
};

}  // namespace rivet::client
