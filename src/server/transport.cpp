#include "server/transport.hpp"

#include <format>
#include <utility>

#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

namespace rivet::server {
namespace {

std::string describe_peer(const asio::ip::tcp::socket& socket) {
    asio::error_code ec;
    const asio::ip::tcp::endpoint remote = socket.remote_endpoint(ec);
    if (ec) {
        return "unknown";
    }
    return std::format("{}:{}", remote.address().to_string(), remote.port());
}

}  // namespace

TcpTransport::TcpTransport(asio::ip::tcp::socket socket)
    : socket_(std::move(socket)), peer_(describe_peer(socket_)) {
    asio::error_code ignored;
    // Responses are small and latency-sensitive; never wait to coalesce them.
    socket_.set_option(asio::ip::tcp::no_delay(true), ignored);
}

asio::awaitable<std::size_t> TcpTransport::read_some(MutableByteSpan into, asio::error_code& ec) {
    co_return co_await socket_.async_read_some(asio::buffer(into.data(), into.size()),
                                               asio::redirect_error(asio::use_awaitable, ec));
}

asio::awaitable<void> TcpTransport::write(std::span<const asio::const_buffer> buffers,
                                          asio::error_code& ec) {
    co_await asio::async_write(socket_, buffers, asio::redirect_error(asio::use_awaitable, ec));
}

void TcpTransport::shutdown_send() noexcept {
    asio::error_code ignored;
    socket_.shutdown(asio::ip::tcp::socket::shutdown_send, ignored);
}

void TcpTransport::close() noexcept {
    asio::error_code ignored;
    socket_.close(ignored);
}

}  // namespace rivet::server
