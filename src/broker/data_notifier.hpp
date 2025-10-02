#pragma once

// Wakes long-polling fetches when a partition's high watermark moves past the
// offset they are waiting at.
//
// Each waiter owns a steady_timer on its own executor, armed for its fetch
// deadline. A notification cancels the timer, which completes the waiter's
// async_wait early; expiry means the deadline passed. Cancellation is posted to
// the timer's executor because timers are not thread-safe. Thread-safe; `mu_`
// is held only to update the waiter list.

#include <cstdint>
#include <list>
#include <memory>
#include <mutex>

#include <asio/steady_timer.hpp>

namespace rivet::broker {

class DataNotifier {
  public:
    struct Waiter {
        std::uint64_t offset = 0;
        std::shared_ptr<asio::steady_timer> timer;
    };
    using Registration = std::list<Waiter>::iterator;

    DataNotifier() = default;
    DataNotifier(const DataNotifier&) = delete;
    DataNotifier& operator=(const DataNotifier&) = delete;

    // The caller must re-check the high watermark after registering, so a
    // notification that raced with registration cannot be lost.
    [[nodiscard]] Registration add(std::uint64_t offset, std::shared_ptr<asio::steady_timer> timer);
    void remove(Registration registration);

    // Wakes every waiter whose offset is below `high_watermark`.
    void notify(std::uint64_t high_watermark);
    // Wakes every waiter, e.g. because the partition is closing.
    void notify_all();

    [[nodiscard]] std::size_t waiting() const;

  private:
    static void wake(const Waiter& waiter);

    mutable std::mutex mu_;
    std::list<Waiter> waiters_;
};

}  // namespace rivet::broker
