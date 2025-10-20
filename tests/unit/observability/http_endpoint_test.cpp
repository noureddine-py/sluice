#include "observability/http_endpoint.hpp"

#include <chrono>
#include <thread>

#include <asio/connect.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <gtest/gtest.h>

namespace rivet::obs {
namespace {

using namespace std::chrono_literals;
using asio::ip::tcp;

class HttpEndpointTest : public ::testing::Test {
  protected:
    asio::io_context io_;
    std::optional<asio::executor_work_guard<asio::io_context::executor_type>> work_{
        asio::make_work_guard(io_)};
    bool ready_ = true;
    std::unique_ptr<HttpEndpoint> endpoint_;
    std::thread thread_;

    void start(HttpEndpointOptions options = {}) {
        endpoint_ = std::make_unique<HttpEndpoint>(
            io_,
            operational_handler(OperationalHandlers{
                .ready =
                    [this](std::string& reasons) {
                        if (!ready_) {
                            reasons = "partition orders/1 failed: corrupt_data\n";
                        }
                        return ready_;
                    },
                .metrics = [] { return std::string("rivet_up 1\n"); }}),
            options);
        ASSERT_TRUE(endpoint_->start(tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0)).ok());
        thread_ = std::thread([this] { io_.run(); });
    }

    void TearDown() override {
        if (endpoint_) {
            endpoint_->stop();
        }
        work_.reset();
        io_.stop();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    // Sends raw bytes and reads until the server closes the connection.
    std::string exchange(std::string_view request) {
        asio::io_context client;
        tcp::socket s(client);
        s.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), endpoint_->port()));
        asio::write(s, asio::buffer(request));
        std::string response;
        asio::error_code ec;
        asio::read(s, asio::dynamic_buffer(response), ec);
        EXPECT_EQ(ec, asio::error::eof);
        return response;
    }
};

TEST_F(HttpEndpointTest, OperationalPaths) {
    start();
    const std::string live = exchange("GET /livez HTTP/1.1\r\nHost: x\r\n\r\n");
    EXPECT_TRUE(live.starts_with("HTTP/1.1 200 OK\r\n")) << live;
    EXPECT_NE(live.find("Content-Length: 5\r\n"), std::string::npos);
    EXPECT_TRUE(live.ends_with("\r\n\r\nlive\n"));

    EXPECT_TRUE(exchange("GET /readyz HTTP/1.1\r\n\r\n").ends_with("ready\n"));
    ready_ = false;
    const std::string not_ready = exchange("GET /readyz?verbose=1 HTTP/1.1\r\n\r\n");
    EXPECT_TRUE(not_ready.starts_with("HTTP/1.1 503 Service Unavailable")) << not_ready;
    EXPECT_NE(not_ready.find("orders/1 failed"), std::string::npos);

    const std::string metrics = exchange("GET /metrics HTTP/1.0\r\n\r\n");
    EXPECT_NE(metrics.find("Content-Type: text/plain; version=0.0.4"), std::string::npos);
    EXPECT_TRUE(metrics.ends_with("rivet_up 1\n"));
}

TEST_F(HttpEndpointTest, RejectsWhatItDoesNotServe) {
    start();
    EXPECT_TRUE(exchange("GET /nope HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 404"));
    EXPECT_TRUE(exchange("POST /metrics HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 405"));
    EXPECT_TRUE(exchange("garbage\r\n\r\n").starts_with("HTTP/1.1 400"));
    EXPECT_TRUE(exchange("GET / SPDY/3\r\n\r\n").starts_with("HTTP/1.1 400"));
    const std::string big = "GET /metrics HTTP/1.1\r\nX: " + std::string(9000, 'a') + "\r\n\r\n";
    EXPECT_TRUE(exchange(big).starts_with("HTTP/1.1 431")) << "head is bounded at 8 KiB";
}

TEST_F(HttpEndpointTest, SilentClientIsDisconnectedAtDeadline) {
    start(HttpEndpointOptions{.deadline = 200ms});
    asio::io_context client;
    tcp::socket s(client);
    s.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), endpoint_->port()));
    const auto started = std::chrono::steady_clock::now();
    std::array<char, 16> buf{};
    asio::error_code ec;
    (void)s.read_some(asio::buffer(buf), ec);
    EXPECT_TRUE(ec == asio::error::eof || ec == asio::error::connection_reset) << ec.message();
    EXPECT_LT(std::chrono::steady_clock::now() - started, 5s);
}

TEST_F(HttpEndpointTest, ConnectionLimitShedsExtraConnections) {
    start(HttpEndpointOptions{.max_connections = 2, .deadline = 3s});
    asio::io_context client;
    std::vector<tcp::socket> idle;
    for (int i = 0; i < 2; ++i) {
        idle.emplace_back(client);
        idle.back().connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), endpoint_->port()));
    }
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (endpoint_->active_connections() < 2 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(5ms);
    }
    ASSERT_EQ(endpoint_->active_connections(), 2U);
    tcp::socket extra(client);
    extra.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), endpoint_->port()));
    std::array<char, 16> buf{};
    asio::error_code ec;
    (void)extra.read_some(asio::buffer(buf), ec);
    EXPECT_TRUE(ec == asio::error::eof || ec == asio::error::connection_reset) << ec.message();
}

}  // namespace
}  // namespace rivet::obs
