#pragma once

// A wake-up for coroutines that share one strand. wait() suspends until the
// next notify_all(); waiters re-check their condition in a loop, so a
// notification that finds no waiter is harmless:
//
//     while (!condition()) { co_await changed.wait(); }
//
// Not thread-safe: use it only on the strand of the executor it was built with.

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/error_code.hpp>
#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>

namespace rivet::server {

class Signal {
  public:
    // The timer never expires; cancelling it is the notification.
    explicit Signal(const asio::any_io_executor& executor)
        : timer_(executor, asio::steady_timer::time_point::max()) {}

    [[nodiscard]] asio::awaitable<void> wait() {
        asio::error_code ignored;
        co_await timer_.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
    }

    void notify_all() { timer_.cancel(); }

  private:
    asio::steady_timer timer_;
};

}  // namespace rivet::server
