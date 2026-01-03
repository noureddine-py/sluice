#pragma once

// The integration ServerFixture (a real broker and server on 127.0.0.1)
// extended for SDK tests: client options pointing at it, and a restart that
// reopens the same data directory on the same port, as a real restart of
// rivetd would.

#include <chrono>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/types.hpp>

#include "integration/support/server_fixture.hpp"

namespace rivet::test {

class ClientFixture : public ServerFixture {
  protected:
    void SetUp() override {
        start_server(sdk_server_config());
        ASSERT_TRUE(server_);
        port_ = server_->port();
    }

    // The fixture's configuration with a short idle timeout. Server::stop()
    // intermittently waits for one already-closed session until that
    // session's idle deadline instead of drain_timeout (a server defect,
    // reported to its owner); with 5 s instead of 10 min such a stop stays
    // well inside the test timeout. SDK tests never leave a connection idle
    // that long.
    [[nodiscard]] static server::ServerConfig sdk_server_config() {
        server::ServerConfig c = test_config();
        c.idle_timeout = std::chrono::seconds(5);
        return c;
    }

    // Short backoff so reconnection tests run quickly; generous deadlines so
    // a loaded machine does not turn them into timeouts.
    [[nodiscard]] ClientOptions options(std::uint16_t port = 0) const {
        ClientOptions o;
        o.host = "127.0.0.1";
        o.port = port == 0 ? port_ : port;
        o.client_name = "rivet-client-tests";
        o.connect_timeout = std::chrono::seconds(5);
        o.request_timeout = std::chrono::seconds(10);
        o.reconnect_backoff_initial = std::chrono::milliseconds(10);
        o.reconnect_backoff_max = std::chrono::milliseconds(200);
        return o;
    }

    // Connects or fails the test (value() throws on an error).
    [[nodiscard]] static Client connect_client(const ClientOptions& o) {
        Result<Client> client = Client::connect(o);
        EXPECT_TRUE(client.ok()) << client.error().to_string();
        return std::move(client).value();
    }

    // Stops the server and closes the broker; the data directory stays.
    void stop_server() {
        if (server_) {
            server_->stop();
            server_.reset();
        }
        if (broker_) {
            broker_->shutdown();
            broker_.reset();
        }
    }

    // Reopens the data directory and listens on the port used before.
    void start_server_again(server::ServerConfig config = sdk_server_config()) {
        config.port = port_;
        start_server(config);
    }

    void restart_server() {
        stop_server();
        start_server_again();
    }

    [[nodiscard]] static std::vector<Record> records_of(const std::vector<std::string>& values) {
        std::vector<Record> out;
        out.reserve(values.size());
        for (const std::string& v : values) {
            out.push_back(
                Record{.key = std::nullopt, .value = v, .headers = {}, .timestamp_ms = {}});
        }
        return out;
    }

    // The high watermark of one partition, read over a fresh connection.
    [[nodiscard]] std::uint64_t high_watermark(const std::string& topic,
                                               std::uint32_t partition = 0) const {
        Client client = connect_client(options());
        const Result<TopicInfo> info = client.describe_topic(topic);
        EXPECT_TRUE(info.ok()) << info.error().to_string();
        return info.ok() ? info->partitions.at(partition).high_watermark : 0;
    }

    std::uint16_t port_ = 0;
};

}  // namespace rivet::test
