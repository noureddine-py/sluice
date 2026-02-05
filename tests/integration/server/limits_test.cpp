// The server's limits and lifecycle under a real client: timeouts,
// backpressure, bounded buffering, the connection limit, peer disconnects and
// orderly shutdown.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <gtest/gtest.h>

#include "integration/support/server_fixture.hpp"
#include "protocol/status_messages.hpp"
#include "support/batches.hpp"

namespace rivet::test {
namespace {

using namespace std::chrono_literals;
using protocol::MessageType;

class LimitsTest : public ServerFixture {};

// The last frame before the server closed the connection.
Result<protocol::Frame> last_frame_before_close(TestClient& client,
                                                std::chrono::milliseconds timeout = kWireTimeout) {
    RIVET_ASSIGN_OR_RETURN(std::vector<protocol::Frame> frames, client.read_until_closed(timeout));
    if (frames.empty()) {
        return make_error(ErrorCode::not_found, "the server closed without a frame");
    }
    return std::move(frames.back());
}

protocol::FetchRequest long_poll(const std::string& topic, std::uint32_t wait_ms = 20'000) {
    return {.topic = topic,
            .partition = 0,
            .offset = 0,
            .max_bytes = 1U << 20U,
            .max_wait_ms = wait_ms};
}

TEST_F(LimitsTest, AConnectionThatNeverSaysHelloIsClosed) {
    server::ServerConfig config = test_config();
    config.handshake_timeout = 200ms;
    start_server(config);
    std::unique_ptr<TestClient> client = connect();
    ASSERT_TRUE(client);
    const auto goodbye = last_frame_before_close(*client);
    ASSERT_TRUE(goodbye.ok()) << goodbye.error().to_string();
    EXPECT_EQ(goodbye->header.type, MessageType::goodbye);
    EXPECT_EQ(status_of(*goodbye).code(), ErrorCode::timed_out);
}

TEST_F(LimitsTest, AnIdleSessionIsClosedButActivityKeepsItOpen) {
    server::ServerConfig config = test_config();
    config.idle_timeout = 300ms;
    start_server(config);
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    // Requests more often than the timeout keep the session alive.
    const auto busy_until = std::chrono::steady_clock::now() + 700ms;
    while (std::chrono::steady_clock::now() < busy_until) {
        ASSERT_TRUE(client->call(protocol::ServerStatusRequest{}).ok());
        std::this_thread::sleep_for(50ms);
    }
    const auto goodbye = last_frame_before_close(*client);
    ASSERT_TRUE(goodbye.ok()) << goodbye.error().to_string();
    EXPECT_EQ(goodbye->header.type, MessageType::goodbye);
    EXPECT_EQ(status_of(*goodbye).code(), ErrorCode::timed_out);
}

TEST_F(LimitsTest, AtTheInFlightLimitRequestsAreDelayedNotFailed) {
    server::ServerConfig config = test_config();
    config.max_in_flight_requests = 2;
    start_server(config);
    create_topic("quiet");
    std::unique_ptr<TestClient> consumer = open_session();
    std::unique_ptr<TestClient> producer = open_session();
    ASSERT_TRUE(consumer && producer);

    ASSERT_TRUE(consumer->send(long_poll("quiet"), 1).ok());
    ASSERT_TRUE(consumer->send(long_poll("quiet"), 2).ok());
    ASSERT_TRUE(consumer->send(protocol::ServerStatusRequest{}, 3).ok());
    ASSERT_TRUE(eventually([&] { return server_->stats().in_flight_requests == 2; }));
    // The server is not reading the third request, so it is not answered...
    EXPECT_EQ(consumer->read_frame(300ms).code(), ErrorCode::timed_out);
    EXPECT_EQ(server_->stats().in_flight_requests, 2U);

    // ...until a slot frees up; then it completes normally.
    ASSERT_TRUE(producer
                    ->call(protocol::PublishRequest{
                        .topic = "quiet", .partition = 0, .batch = make_batch(0, {"go"})})
                    .ok());
    std::vector<std::uint64_t> answered;
    for (int i = 0; i < 3; ++i) {
        const auto frame = consumer->read_frame();
        ASSERT_TRUE(frame.ok()) << frame.error().to_string();
        EXPECT_TRUE(status_of(*frame).ok());
        answered.push_back(frame->header.correlation_id);
    }
    // Request 3 was read only after a long poll finished and freed a slot.
    EXPECT_NE(answered.front(), 3U);
    EXPECT_EQ(std::ranges::count(answered, 3U), 1);
}

TEST_F(LimitsTest, ASlowConsumerCannotGrowTheServersBuffers) {
    server::ServerConfig config = test_config();
    config.max_in_flight_requests = 4;
    config.max_outbound_bytes = 256U << 10U;
    start_server(config);
    create_topic("large");
    std::unique_ptr<TestClient> producer = open_session();
    ASSERT_TRUE(producer);
    const std::string value(256U << 10U, 'x');
    ASSERT_TRUE(producer
                    ->call(protocol::PublishRequest{
                        .topic = "large", .partition = 0, .batch = make_batch(0, {value})})
                    .ok());

    // A client that asks for far more than it reads: 128 responses of about
    // 256 KiB each, 32 MiB in all, with a receive window of 64 KiB.
    auto connected = TestClient::connect(server_->port(), kWireTimeout, 64 << 10);
    ASSERT_TRUE(connected.ok());
    std::unique_ptr<TestClient> consumer = std::move(connected).value();
    ASSERT_TRUE(consumer->hello().ok());
    constexpr int kRequests = 128;
    for (int i = 1; i <= kRequests; ++i) {
        ASSERT_TRUE(consumer
                        ->send(
                            protocol::FetchRequest{
                                .topic = "large", .partition = 0, .offset = 0, .max_bytes = 1},
                            static_cast<std::uint64_t>(i))
                        .ok());
    }
    // Backpressure engages: the session fills its outbound budget and stops.
    ASSERT_TRUE(eventually(
        [&] { return server_->stats().outbound_bytes >= config.max_outbound_bytes; }, 10s));

    // Queued response bytes never exceed the documented bound: the budget
    // plus the responses of the requests already in flight when it was hit.
    const std::size_t response_bytes = value.size() + (4U << 10U);
    const std::size_t bound =
        config.max_outbound_bytes + config.max_in_flight_requests * response_bytes;
    EXPECT_LE(server_->stats().peak_session_outbound_bytes, bound);
    EXPECT_LE(server_->stats().in_flight_requests, config.max_in_flight_requests);

    // Nothing was dropped: once the client reads, every request is answered.
    for (int i = 0; i < kRequests; ++i) {
        const auto frame = consumer->read_frame(10s);
        ASSERT_TRUE(frame.ok()) << i << ": " << frame.error().to_string();
        ASSERT_TRUE(status_of(*frame).ok());
    }
    EXPECT_LE(server_->stats().peak_session_outbound_bytes, bound);
}

TEST_F(LimitsTest, ConnectionsBeyondTheLimitAreTurnedAway) {
    server::ServerConfig config = test_config();
    config.max_connections = 2;
    start_server(config);
    std::unique_ptr<TestClient> first = open_session();
    std::unique_ptr<TestClient> second = open_session();
    ASSERT_TRUE(first && second);

    std::unique_ptr<TestClient> third = connect();
    ASSERT_TRUE(third);
    const auto goodbye = last_frame_before_close(*third);
    ASSERT_TRUE(goodbye.ok()) << goodbye.error().to_string();
    EXPECT_EQ(goodbye->header.type, MessageType::goodbye);
    EXPECT_EQ(status_of(*goodbye).code(), ErrorCode::resource_exhausted);
    EXPECT_EQ(server_->stats().rejected_connections, 1U);

    // A slot freed by a closing client is available again.
    first->close();
    ASSERT_TRUE(eventually([&] { return server_->stats().active_connections == 1; }));
    std::unique_ptr<TestClient> fourth = open_session();
    ASSERT_TRUE(fourth);
    EXPECT_TRUE(fourth->call(protocol::ServerStatusRequest{}).ok());
}

TEST_F(LimitsTest, APeerThatDisconnectsMidResponseLeavesNothingBehind) {
    start_server();
    create_topic("big");
    std::unique_ptr<TestClient> producer = open_session();
    ASSERT_TRUE(producer);
    ASSERT_TRUE(
        producer
            ->call(protocol::PublishRequest{.topic = "big",
                                            .partition = 0,
                                            .batch = make_batch(0, {std::string(1U << 20U, 'b')})})
            .ok());
    {
        std::unique_ptr<TestClient> vanishing = open_session();
        ASSERT_TRUE(vanishing);
        for (std::uint64_t id = 1; id <= 8; ++id) {
            ASSERT_TRUE(
                vanishing
                    ->send(protocol::FetchRequest{.topic = "big", .partition = 0, .max_bytes = 1},
                           id)
                    .ok());
        }
    }  // closed without reading anything
    ASSERT_TRUE(eventually([&] {
        const server::ServerStats stats = server_->stats();
        return stats.active_connections == 1 && stats.in_flight_requests == 0
               && stats.outbound_bytes == 0;
    }));
    EXPECT_TRUE(producer->call(protocol::ServerStatusRequest{}).ok());
}

TEST_F(LimitsTest, AHalfClosedClientStillGetsItsResponses) {
    start_server();
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    ASSERT_TRUE(client->send(protocol::ServerStatusRequest{}, 1).ok());
    ASSERT_TRUE(client->send(protocol::ServerStatusRequest{}, 2).ok());
    client->shutdown_send();
    const auto frames = client->read_until_closed();
    ASSERT_TRUE(frames.ok()) << frames.error().to_string();
    ASSERT_EQ(frames->size(), 2U);
    EXPECT_TRUE(status_of((*frames)[0]).ok());
    EXPECT_TRUE(status_of((*frames)[1]).ok());
}

TEST_F(LimitsTest, ShutdownEndsLongPollsAndSaysGoodbye) {
    start_server();
    create_topic("idle");
    std::unique_ptr<TestClient> polling = open_session();
    std::unique_ptr<TestClient> quiet = open_session();
    ASSERT_TRUE(polling && quiet);
    ASSERT_TRUE(polling->send(long_poll("idle", 30'000), 1).ok());
    ASSERT_TRUE(eventually([&] { return server_->stats().in_flight_requests == 1; }));

    const auto started = std::chrono::steady_clock::now();
    std::thread stopper([this] { server_->stop(); });

    // The long poll is answered (it did not get its 30 s), then Goodbye.
    const auto frames = polling->read_until_closed();
    ASSERT_TRUE(frames.ok()) << frames.error().to_string();
    ASSERT_EQ(frames->size(), 2U);
    EXPECT_EQ((*frames)[0].header.correlation_id, 1U);
    EXPECT_EQ(status_of((*frames)[0]).code(), ErrorCode::unavailable);
    EXPECT_EQ((*frames)[1].header.type, MessageType::goodbye);
    EXPECT_EQ(status_of((*frames)[1]).code(), ErrorCode::unavailable);

    const auto goodbye = last_frame_before_close(*quiet);
    ASSERT_TRUE(goodbye.ok());
    EXPECT_EQ(status_of(*goodbye).code(), ErrorCode::unavailable);

    stopper.join();
    EXPECT_LT(std::chrono::steady_clock::now() - started, test_config().drain_timeout + 2s);
    EXPECT_EQ(server_->stats().active_connections, 0U);
    EXPECT_FALSE(TestClient::connect(server_->port(), 500ms).ok());
}

TEST_F(LimitsTest, StopFinishesWithinTheDrainBoundWhateverPhaseSessionsAreIn) {
    // Regression: a session that closed before its watchdog first ran kept
    // the watchdog asleep until the idle deadline, ten minutes away by
    // default, and stop() waited for it. The idle timeout here is the
    // default; stop() must not depend on it.
    server::ServerConfig config = test_config();
    config.drain_timeout = 1s;
    ASSERT_EQ(config.idle_timeout, server::ServerConfig{}.idle_timeout);
    start_server(config);
    create_topic("phases");

    // Peers that connect and reset at once, racing the session's start.
    asio::io_context io;
    for (int i = 0; i < 200; ++i) {
        asio::ip::tcp::socket socket(io);
        socket.connect(
            asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), server_->port()));
        socket.set_option(asio::socket_base::linger(true, 0));  // close sends RST
        if (i % 2 == 0) {
            const Bytes partial(10, std::byte{0x52});
            asio::error_code ignored;
            socket.write_some(asio::buffer(partial), ignored);
        }
    }
    // A session in each phase: handshake (no Hello), open and idle, open with
    // a long poll in flight, and closing after a malformed body.
    std::unique_ptr<TestClient> handshaking = connect();
    std::unique_ptr<TestClient> idle = open_session();
    std::unique_ptr<TestClient> polling = open_session();
    std::unique_ptr<TestClient> malformed = open_session();
    ASSERT_TRUE(handshaking && idle && polling && malformed);
    ASSERT_TRUE(polling->send(long_poll("phases", 30'000), 1).ok());
    ASSERT_TRUE(malformed->send_frame(MessageType::create_topic, 1, as_bytes("\x05")).ok());
    ASSERT_TRUE(eventually([&] { return server_->stats().in_flight_requests == 1; }));

    const auto started = std::chrono::steady_clock::now();
    server_->stop();
    const auto took = std::chrono::steady_clock::now() - started;
    // drain_timeout, then at most a second of linger for peers that never
    // close their end.
    EXPECT_LT(took, config.drain_timeout + 1s + 2s);
    EXPECT_EQ(server_->stats().active_connections, 0U);
}

}  // namespace
}  // namespace rivet::test
