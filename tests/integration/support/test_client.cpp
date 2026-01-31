#include "integration/support/test_client.hpp"

#include <optional>

#include <asio/connect.hpp>
#include <asio/write.hpp>
#include <openssl/ssl.h>

#include "base/try.hpp"
#include "security/tls.hpp"

namespace rivet::test {
namespace {

constexpr std::size_t kReadSize = 64U << 10U;

}  // namespace

TestClient::TestClient() : socket_(io_), buffer_(kReadSize) {}

TestClient::~TestClient() {
    close();
}

Result<std::unique_ptr<TestClient>> TestClient::connect(std::uint16_t port,
                                                        std::chrono::milliseconds timeout,
                                                        int receive_buffer_bytes) {
    auto client = std::make_unique<TestClient>();
    const asio::ip::tcp::endpoint endpoint(asio::ip::make_address("127.0.0.1"), port);
    if (receive_buffer_bytes > 0) {
        // Set before connecting so the window advertised from the start is small.
        client->socket_.open(endpoint.protocol());
        client->socket_.set_option(asio::socket_base::receive_buffer_size(receive_buffer_bytes));
    }
    std::optional<asio::error_code> result;
    client->socket_.async_connect(endpoint, [&result](const asio::error_code& ec) { result = ec; });
    client->io_.run_for(timeout);
    if (!result || *result) {
        return make_error(ErrorCode::connection_lost, "cannot connect to port {}: {}", port,
                          result ? result->message() : "timed out");
    }
    return client;
}

Result<std::unique_ptr<TestClient>> TestClient::connect_tls(std::uint16_t port,
                                                            const std::string& ca_file,
                                                            const std::string& host,
                                                            std::chrono::milliseconds timeout) {
    RIVET_ASSIGN_OR_RETURN(std::unique_ptr<TestClient> client, connect(port, timeout));
    RIVET_ASSIGN_OR_RETURN(client->tls_context_, security::make_client_tls_context(ca_file));
    client->tls_.emplace(std::move(client->socket_), *client->tls_context_);
    RIVET_TRY(security::prepare_client_stream(*client->tls_, host));
    std::optional<asio::error_code> result;
    client->tls_->async_handshake(asio::ssl::stream_base::client,
                                  [&result](const asio::error_code& ec) { result = ec; });
    client->io_.restart();
    client->io_.run_for(timeout);
    if (!result || *result) {
        return make_error(ErrorCode::connection_lost, "TLS handshake failed: {}",
                          result ? result->message() : "timed out");
    }
    return client;
}

Status TestClient::send_bytes(ByteSpan bytes, std::chrono::milliseconds timeout) {
    std::optional<asio::error_code> result;
    async_write_all(asio::buffer(bytes.data(), bytes.size()),
                    [&result](const asio::error_code& ec, std::size_t) { result = ec; });
    io_.restart();
    io_.run_for(timeout);
    if (!result) {
        tcp().cancel();
        io_.restart();
        io_.run();
        return make_error(ErrorCode::timed_out, "send of {} bytes did not complete", bytes.size());
    }
    if (*result) {
        return make_error(ErrorCode::connection_lost, "send failed: {}", result->message());
    }
    return {};
}

Status TestClient::send_frame(protocol::MessageType type, std::uint64_t correlation_id,
                              ByteSpan payload, protocol::FrameFlags flags) {
    RIVET_ASSIGN_OR_RETURN(const Bytes frame,
                           protocol::encode_frame(type, flags, correlation_id, payload));
    return send_bytes(frame);
}

Result<protocol::Frame> TestClient::read_frame(std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        if (!pending_.empty()) {
            RIVET_ASSIGN_OR_RETURN(std::optional<protocol::Frame> frame, decoder_.next(pending_));
            if (frame) {
                return std::move(*frame);
            }
        }
        if (closed_) {
            return make_error(ErrorCode::connection_lost, "the server closed the connection");
        }
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (remaining <= std::chrono::milliseconds::zero()) {
            return make_error(ErrorCode::timed_out, "no frame within {} ms", timeout.count());
        }
        std::optional<asio::error_code> result;
        std::size_t received = 0;
        async_read_some(asio::buffer(buffer_), [&](const asio::error_code& ec, std::size_t n) {
            result = ec;
            received = n;
        });
        io_.restart();
        io_.run_for(remaining);
        if (!result) {
            tcp().cancel();
            io_.restart();
            io_.run();
            return make_error(ErrorCode::timed_out, "no frame within {} ms", timeout.count());
        }
        if (*result) {
            closed_ = true;
            continue;  // decode nothing more; report the close
        }
        pending_ = ByteSpan(buffer_.data(), received);
    }
}

Result<std::vector<protocol::Frame>> TestClient::read_until_closed(
    std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    std::vector<protocol::Frame> frames;
    for (;;) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        Result<protocol::Frame> frame =
            read_frame(std::max(remaining, std::chrono::milliseconds(1)));
        if (frame.ok()) {
            frames.push_back(std::move(frame).value());
            continue;
        }
        if (frame.code() == ErrorCode::connection_lost) {
            return frames;
        }
        return std::move(frame).error();
    }
}

Result<protocol::HelloResponse> TestClient::hello(std::uint32_t max_payload_size,
                                                  protocol::ProtocolVersionRange versions) {
    const protocol::HelloRequest request{
        .versions = versions, .max_payload_size = max_payload_size, .client_name = "rivet-tests"};
    RIVET_ASSIGN_OR_RETURN(const protocol::Frame frame, this->request(request));
    RIVET_ASSIGN_OR_RETURN(const protocol::ResponseEnvelope envelope,
                           protocol::decode_response_envelope(frame.payload));
    RIVET_TRY(envelope.status);
    return protocol::HelloResponse::decode(envelope.body, versions);
}

Result<protocol::Frame> TestClient::expect_response(protocol::MessageType type,
                                                    std::uint64_t correlation_id,
                                                    std::chrono::milliseconds timeout) {
    RIVET_ASSIGN_OR_RETURN(protocol::Frame frame, read_frame(timeout));
    if (frame.header.type != type || frame.header.correlation_id != correlation_id
        || !frame.header.flags.response) {
        return make_error(
            ErrorCode::protocol_error, "expected the {} response to {}, got {} for {} (status: {})",
            to_string(type), correlation_id, to_string(frame.header.type),
            frame.header.correlation_id,
            status_of(frame).code() == ErrorCode::ok ? std::string("ok")
                                                     : status_of(frame).error().to_string());
    }
    return frame;
}

Result<FetchedBatches> TestClient::fetch(const protocol::FetchRequest& request,
                                         std::chrono::milliseconds timeout) {
    RIVET_ASSIGN_OR_RETURN(const protocol::Frame frame, this->request(request, timeout));
    return fetched_batches_of(frame);
}

std::string TestClient::tls_version() {
    return tls_ ? std::string(SSL_get_version(tls_->native_handle())) : std::string();
}

void TestClient::shutdown_send() {
    asio::error_code ignored;
    tcp().shutdown(asio::ip::tcp::socket::shutdown_send, ignored);
}

void TestClient::close() {
    asio::error_code ignored;
    tcp().close(ignored);
    closed_ = true;
}

Status status_of(const protocol::Frame& frame) {
    RIVET_ASSIGN_OR_RETURN(const protocol::ResponseEnvelope envelope,
                           protocol::decode_response_envelope(frame.payload));
    return envelope.status;
}

Result<FetchedBatches> fetched_batches_of(const protocol::Frame& frame) {
    RIVET_ASSIGN_OR_RETURN(const protocol::ResponseEnvelope envelope,
                           protocol::decode_response_envelope(frame.payload));
    RIVET_TRY(envelope.status);
    RIVET_ASSIGN_OR_RETURN(const protocol::FetchResponse response,
                           protocol::FetchResponse::decode(envelope.body));
    return FetchedBatches{.log_start_offset = response.log_start_offset,
                          .high_watermark = response.high_watermark,
                          .batches = Bytes(response.batches.begin(), response.batches.end())};
}

}  // namespace rivet::test
