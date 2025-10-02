#include "broker/data_notifier.hpp"

#include <asio/post.hpp>

namespace rivet::broker {

DataNotifier::Registration DataNotifier::add(std::uint64_t offset,
                                             std::shared_ptr<asio::steady_timer> timer) {
    const std::scoped_lock lock(mu_);
    return waiters_.insert(waiters_.end(), Waiter{offset, std::move(timer)});
}

void DataNotifier::remove(Registration registration) {
    const std::scoped_lock lock(mu_);
    waiters_.erase(registration);
}

void DataNotifier::wake(const Waiter& waiter) {
    // The timer's executor serialises access to it; a cancel that arrives
    // after the wait already completed is harmless.
    asio::post(waiter.timer->get_executor(), [timer = waiter.timer] { timer->cancel(); });
}

void DataNotifier::notify(std::uint64_t high_watermark) {
    const std::scoped_lock lock(mu_);
    for (const Waiter& w : waiters_) {
        if (w.offset < high_watermark) {
            wake(w);
        }
    }
}

void DataNotifier::notify_all() {
    const std::scoped_lock lock(mu_);
    for (const Waiter& w : waiters_) {
        wake(w);
    }
}

std::size_t DataNotifier::waiting() const {
    const std::scoped_lock lock(mu_);
    return waiters_.size();
}

}  // namespace rivet::broker
