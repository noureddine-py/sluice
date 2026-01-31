#pragma once

// The byte stream a session runs over: plain TCP or TLS. Sessions see only
// this interface.
//
// A transport is used only on its session's strand. handshake() completes
// before anything else is used; after it, read_some() and write() may be
// outstanding at the same time (one each); close() completes both with an
// error.

#include <cstddef>
#include <span>
#include <string>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/buffer.hpp>
#include <asio/error_code.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/ssl/stream.hpp>

#include "base/bytes.hpp"

namespace rivet::server {

class Transport {
  public:
    Transport() = default;
    Transport(const Transport&) = delete;
    Transport& operator=(const Transport&) = delete;
    virtual ~Transport() = default;

    // The session's strand.
    [[nodiscard]] virtual asio::any_io_executor executor() = 0;
    // Establishes the stream (the TLS handshake); a no-op for plain TCP. The
    // session's handshake timeout bounds it.
    [[nodiscard]] virtual asio::awaitable<void> handshake(asio::error_code& ec) = 0;
    // Reads at least one byte; 0 with asio::error::eof at end of stream.
    [[nodiscard]] virtual asio::awaitable<std::size_t> read_some(MutableByteSpan into,
                                                                 asio::error_code& ec) = 0;
    // Writes every byte of `buffers` or fails.
    [[nodiscard]] virtual asio::awaitable<void> write(std::span<const asio::const_buffer> buffers,
                                                      asio::error_code& ec) = 0;
    // Ends the sending direction once queued bytes are sent (TCP FIN).
    virtual void shutdown_send() noexcept = 0;
    virtual void close() noexcept = 0;
    // The peer's address, for logs.
    [[nodiscard]] virtual const std::string& peer() const noexcept = 0;
};

class TcpTransport final : public Transport {
  public:
    // `socket` must be bound to the session's strand.
    explicit TcpTransport(asio::ip::tcp::socket socket);

    [[nodiscard]] asio::any_io_executor executor() override { return socket_.get_executor(); }
    [[nodiscard]] asio::awaitable<void> handshake(asio::error_code& ec) override;
    [[nodiscard]] asio::awaitable<std::size_t> read_some(MutableByteSpan into,
                                                         asio::error_code& ec) override;
    [[nodiscard]] asio::awaitable<void> write(std::span<const asio::const_buffer> buffers,
                                              asio::error_code& ec) override;
    void shutdown_send() noexcept override;
    void close() noexcept override;
    [[nodiscard]] const std::string& peer() const noexcept override { return peer_; }

  private:
    asio::ip::tcp::socket socket_;
    std::string peer_;
};

// TLS over TCP, as the server side. Ending the stream sends a TCP FIN but no
// TLS close_notify: the protocol's own framing (Goodbye, length-delimited
// frames) makes a truncated stream detectable, and a close_notify exchange
// would need a read the closing session no longer makes.
class TlsTransport final : public Transport {
  public:
    // `socket` must be bound to the session's strand; `context` must outlive
    // the transport.
    TlsTransport(asio::ip::tcp::socket socket, asio::ssl::context& context);

    [[nodiscard]] asio::any_io_executor executor() override { return stream_.get_executor(); }
    [[nodiscard]] asio::awaitable<void> handshake(asio::error_code& ec) override;
    [[nodiscard]] asio::awaitable<std::size_t> read_some(MutableByteSpan into,
                                                         asio::error_code& ec) override;
    [[nodiscard]] asio::awaitable<void> write(std::span<const asio::const_buffer> buffers,
                                              asio::error_code& ec) override;
    void shutdown_send() noexcept override;
    void close() noexcept override;
    [[nodiscard]] const std::string& peer() const noexcept override { return peer_; }

  private:
    asio::ssl::stream<asio::ip::tcp::socket> stream_;
    std::string peer_;
};

}  // namespace rivet::server
