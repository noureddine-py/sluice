#pragma once

// A small blocking client for server tests, built directly on the protocol
// codecs (not the SDK). Every wait has a deadline; nothing sleeps.
//
// Not thread-safe; use one client per thread.

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/ssl/stream.hpp>
#include <asio/write.hpp>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/envelope.hpp"
#include "protocol/frame.hpp"
#include "protocol/frame_decoder.hpp"
#include "protocol/hello.hpp"
#include "protocol/partition_messages.hpp"

namespace rivet::test {

inline constexpr std::chrono::milliseconds kWireTimeout{5'000};

// A fetch response that owns its batches.
struct FetchedBatches {
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
    Bytes batches;
};

class TestClient {
  public:
    // Connects to 127.0.0.1:port; connection_lost if that fails in time. A
    // small `receive_buffer_bytes` stops the kernel absorbing what the client
    // does not read, so the server feels it at once.
    [[nodiscard]] static Result<std::unique_ptr<TestClient>> connect(
        std::uint16_t port, std::chrono::milliseconds timeout = kWireTimeout,
        int receive_buffer_bytes = 0);

    // Connects and completes a TLS handshake that trusts only `ca_file` and
    // checks that the certificate matches `host`; connection_lost, naming
    // the TLS error, if the handshake fails.
    [[nodiscard]] static Result<std::unique_ptr<TestClient>> connect_tls(
        std::uint16_t port, const std::string& ca_file, const std::string& host = "localhost",
        std::chrono::milliseconds timeout = kWireTimeout);

    TestClient();
    TestClient(const TestClient&) = delete;
    TestClient& operator=(const TestClient&) = delete;
    ~TestClient();

    // ---- raw frames ----
    [[nodiscard]] Status send_bytes(ByteSpan bytes,
                                    std::chrono::milliseconds timeout = kWireTimeout);
    [[nodiscard]] Status send_frame(protocol::MessageType type, std::uint64_t correlation_id,
                                    ByteSpan payload, protocol::FrameFlags flags = {});
    template <typename Message>
    [[nodiscard]] Status send(const Message& message, std::uint64_t correlation_id) {
        Bytes body;
        ByteWriter w(body);
        message.encode(w);
        return send_frame(Message::kType, correlation_id, body);
    }

    // The next frame. timed_out if none arrives in time, connection_lost once
    // the server has closed the connection, or the frame decoder's error.
    [[nodiscard]] Result<protocol::Frame> read_frame(
        std::chrono::milliseconds timeout = kWireTimeout);

    // Reads until the server closes the connection and returns the frames
    // received meanwhile; timed_out if it stays open.
    [[nodiscard]] Result<std::vector<protocol::Frame>> read_until_closed(
        std::chrono::milliseconds timeout = kWireTimeout);

    // ---- protocol ----
    [[nodiscard]] Result<protocol::HelloResponse> hello(
        std::uint32_t max_payload_size = 16U << 20U,
        protocol::ProtocolVersionRange versions = protocol::kSupportedProtocolVersions);

    // Sends `message` with the next correlation id and returns the response
    // frame; any other frame first is a protocol_error.
    template <typename Message>
    [[nodiscard]] Result<protocol::Frame> request(
        const Message& message, std::chrono::milliseconds timeout = kWireTimeout) {
        const std::uint64_t id = next_id();
        RIVET_TRY(send(message, id));
        return expect_response(Message::kType, id, timeout);
    }

    // request(), then the decoded body or the error the server answered with.
    // Not for bodies that view their payload (FetchResponse; use fetch()).
    template <typename Message>
    [[nodiscard]] Result<typename Message::Response> call(
        const Message& message, std::chrono::milliseconds timeout = kWireTimeout) {
        RIVET_ASSIGN_OR_RETURN(const protocol::Frame frame, request(message, timeout));
        RIVET_ASSIGN_OR_RETURN(const protocol::ResponseEnvelope envelope,
                               protocol::decode_response_envelope(frame.payload));
        RIVET_TRY(envelope.status);
        return Message::Response::decode(envelope.body);
    }

    [[nodiscard]] Result<FetchedBatches> fetch(const protocol::FetchRequest& request,
                                               std::chrono::milliseconds timeout = kWireTimeout);

    [[nodiscard]] Result<protocol::Frame> expect_response(protocol::MessageType type,
                                                          std::uint64_t correlation_id,
                                                          std::chrono::milliseconds timeout);

    [[nodiscard]] std::uint64_t next_id() noexcept { return next_id_++; }

    // The negotiated TLS version ("TLSv1.3"), or empty for plain TCP.
    [[nodiscard]] std::string tls_version();

    // Ends the sending direction; the server may still answer.
    void shutdown_send();
    void close();

  private:
    // Read and write through TLS when it was negotiated, else the socket.
    template <typename Buffers, typename Handler>
    void async_read_some(const Buffers& buffers, Handler&& handler) {
        if (tls_) {
            tls_->async_read_some(buffers, std::forward<Handler>(handler));
        } else {
            socket_.async_read_some(buffers, std::forward<Handler>(handler));
        }
    }
    template <typename Buffers, typename Handler>
    void async_write_all(const Buffers& buffers, Handler&& handler) {
        if (tls_) {
            asio::async_write(*tls_, buffers, std::forward<Handler>(handler));
        } else {
            asio::async_write(socket_, buffers, std::forward<Handler>(handler));
        }
    }
    [[nodiscard]] asio::ip::tcp::socket& tcp() { return tls_ ? tls_->next_layer() : socket_; }

    asio::io_context io_;
    asio::ip::tcp::socket socket_;
    std::unique_ptr<asio::ssl::context> tls_context_;
    std::optional<asio::ssl::stream<asio::ip::tcp::socket>> tls_;  // owns the socket once set
    protocol::FrameDecoder decoder_{protocol::kMaxPayloadSize};
    Bytes buffer_;
    ByteSpan pending_;  // bytes read and not yet decoded; aliases buffer_
    std::uint64_t next_id_ = 1;
    bool closed_ = false;
};

// The status a response or Goodbye frame carries (ok for a success).
[[nodiscard]] Status status_of(const protocol::Frame& frame);

// The body of a successful response frame, or the error it carries.
[[nodiscard]] Result<FetchedBatches> fetched_batches_of(const protocol::Frame& frame);

}  // namespace rivet::test
