#include "client/support/fault_proxy.hpp"

#include <array>
#include <exception>
#include <future>

#include <asio/co_spawn.hpp>
#include <asio/connect.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

namespace rivet::test {

struct FaultProxy::Link {
    explicit Link(asio::io_context& io, asio::ip::tcp::socket accepted)
        : client(std::move(accepted)), server(io) {}

    void close() {
        asio::error_code ignored;
        client.close(ignored);
        server.close(ignored);
    }

    asio::ip::tcp::socket client;
    asio::ip::tcp::socket server;
};

namespace {

void rethrow(const std::exception_ptr& error) {
    if (error) {
        std::rethrow_exception(error);
    }
}

}  // namespace

FaultProxy::FaultProxy(std::uint16_t upstream_port)
    : work_(asio::make_work_guard(io_)), acceptor_(io_), upstream_port_(upstream_port) {
    const asio::ip::tcp::endpoint endpoint(asio::ip::make_address("127.0.0.1"), 0);
    acceptor_.open(endpoint.protocol());
    acceptor_.bind(endpoint);
    acceptor_.listen();
    port_ = acceptor_.local_endpoint().port();
    asio::co_spawn(io_, accept_loop(), rethrow);
    thread_ = std::thread([this] { io_.run(); });
}

FaultProxy::~FaultProxy() {
    asio::post(io_, [this] {
        asio::error_code ignored;
        acceptor_.close(ignored);
        for (const std::weak_ptr<Link>& weak : links_) {
            if (const std::shared_ptr<Link> link = weak.lock()) {
                link->close();
            }
        }
        work_.reset();
    });
    thread_.join();
}

void FaultProxy::sever() {
    std::promise<void> done;
    asio::post(io_, [this, &done] {
        for (const std::weak_ptr<Link>& weak : links_) {
            if (const std::shared_ptr<Link> link = weak.lock()) {
                link->close();
            }
        }
        links_.clear();
        drop_responses_.store(false);
        done.set_value();
    });
    done.get_future().wait();
}

asio::awaitable<void> FaultProxy::accept_loop() {
    for (;;) {
        asio::error_code ec;
        asio::ip::tcp::socket client =
            co_await acceptor_.async_accept(asio::redirect_error(asio::use_awaitable, ec));
        if (ec) {
            co_return;  // closed
        }
        asio::co_spawn(io_, serve(std::move(client)), rethrow);
    }
}

asio::awaitable<void> FaultProxy::serve(asio::ip::tcp::socket client) {
    auto link = std::make_shared<Link>(io_, std::move(client));
    links_.push_back(link);
    asio::error_code ec;
    const asio::ip::tcp::endpoint upstream(asio::ip::make_address("127.0.0.1"), upstream_port_);
    co_await link->server.async_connect(upstream, asio::redirect_error(asio::use_awaitable, ec));
    if (ec) {
        link->close();
        co_return;
    }
    asio::co_spawn(io_, pump(link, true), rethrow);
    asio::co_spawn(io_, pump(link, false), rethrow);
}

asio::awaitable<void> FaultProxy::pump(std::shared_ptr<Link> link, bool to_server) {
    asio::ip::tcp::socket& from = to_server ? link->client : link->server;
    asio::ip::tcp::socket& to = to_server ? link->server : link->client;
    std::array<char, 16384> buffer{};
    for (;;) {
        asio::error_code ec;
        const std::size_t n = co_await from.async_read_some(
            asio::buffer(buffer), asio::redirect_error(asio::use_awaitable, ec));
        if (ec) {
            link->close();
            co_return;
        }
        if (!to_server && drop_responses_.load()) {
            dropped_.fetch_add(n);
            continue;
        }
        co_await asio::async_write(to, asio::buffer(buffer.data(), n),
                                   asio::redirect_error(asio::use_awaitable, ec));
        if (ec) {
            link->close();
            co_return;
        }
        if (to_server) {
            to_server_.fetch_add(n);
        }
    }
}

}  // namespace rivet::test
