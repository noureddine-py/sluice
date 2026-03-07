#pragma once

// A TCP proxy between an SDK client and a real server, for network faults
// on real sockets: answers that never come back, and connections cut at a
// chosen moment. It forwards bytes unchanged in both directions until told
// otherwise.
//
// Threading: one owned thread runs the proxy's io_context; it is stopped and
// joined by the destructor. The public methods are thread-safe.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

#include <asio/awaitable.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>

namespace rivet::test {

class FaultProxy {
  public:
    // Listens on 127.0.0.1 (ephemeral port) and forwards to 127.0.0.1:upstream.
    explicit FaultProxy(std::uint16_t upstream_port);
    FaultProxy(const FaultProxy&) = delete;
    FaultProxy& operator=(const FaultProxy&) = delete;
    ~FaultProxy();

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

    // While set, bytes from the server are read and thrown away, so requests
    // still reach the server but their answers never reach the client.
    void drop_responses(bool drop) noexcept { drop_responses_.store(drop); }

    // Closes every proxied connection, on both sides, then stops dropping
    // answers; both happen on the proxy thread, so nothing held back can
    // slip through to the old connection. New connections are accepted and
    // forwarded normally.
    void sever();

    // Bytes forwarded from clients to the server so far.
    [[nodiscard]] std::size_t bytes_to_server() const noexcept { return to_server_.load(); }
    // Bytes from the server thrown away by drop_responses() so far.
    [[nodiscard]] std::size_t bytes_dropped() const noexcept { return dropped_.load(); }

  private:
    struct Link;

    [[nodiscard]] asio::awaitable<void> accept_loop();
    [[nodiscard]] asio::awaitable<void> serve(asio::ip::tcp::socket client);
    [[nodiscard]] asio::awaitable<void> pump(std::shared_ptr<Link> link, bool to_server);

    asio::io_context io_;
    std::optional<asio::executor_work_guard<asio::io_context::executor_type>> work_;
    asio::ip::tcp::acceptor acceptor_;
    std::uint16_t upstream_port_;
    std::uint16_t port_ = 0;
    std::atomic<bool> drop_responses_{false};
    std::atomic<std::size_t> to_server_{0};
    std::atomic<std::size_t> dropped_{0};
    std::vector<std::weak_ptr<Link>> links_;  // proxy thread only
    std::thread thread_;
};

}  // namespace rivet::test
