#include "base/clock.hpp"

namespace rivet {
namespace {

class SystemClock final : public Clock {
  public:
    [[nodiscard]] MonoTime now() const noexcept override { return SteadyClock::now(); }

    [[nodiscard]] std::int64_t wall_time_ms() const noexcept override {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    }
};

}  // namespace

const Clock& system_clock() noexcept {
    static const SystemClock clock;
    return clock;
}

Deadline Deadline::after(std::chrono::nanoseconds timeout, const Clock& clock) noexcept {
    const MonoTime now = clock.now();
    if (timeout <= std::chrono::nanoseconds::zero()) {
        return Deadline(now);
    }
    // Saturate instead of overflowing the time_point representation.
    const auto headroom = MonoTime::max() - now;
    if (timeout >= headroom) {
        return never();
    }
    return Deadline(now + std::chrono::duration_cast<MonoTime::duration>(timeout));
}

bool Deadline::expired(const Clock& clock) const noexcept {
    return !is_never() && clock.now() >= when_;
}

std::chrono::nanoseconds Deadline::remaining(const Clock& clock) const noexcept {
    if (is_never()) {
        return std::chrono::nanoseconds::max();
    }
    const MonoTime now = clock.now();
    if (now >= when_) {
        return std::chrono::nanoseconds::zero();
    }
    return std::chrono::duration_cast<std::chrono::nanoseconds>(when_ - now);
}

}  // namespace rivet
