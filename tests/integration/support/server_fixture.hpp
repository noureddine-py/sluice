#pragma once

// A real Broker on a scratch data directory behind a real Server on
// 127.0.0.1, with an ephemeral port reported by the server.

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "broker/broker.hpp"
#include "integration/support/test_client.hpp"
#include "protocol/topic_messages.hpp"
#include "server/server.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {

class ServerFixture : public ::testing::Test {
  protected:
    static server::ServerConfig test_config() {
        server::ServerConfig c;
        c.port = 0;
        c.io_threads = 2;
        c.drain_timeout = std::chrono::seconds(2);
        return c;
    }

    // Opens the broker on first use and starts a server in front of it.
    void start_server(const server::ServerConfig& config = test_config(),
                      server::ServerSecurity security = {}) {
        if (!broker_) {
            broker::BrokerConfig c;
            c.data_dir = tmp_ / "data";
            c.create_data_dir = true;
            c.storage_threads = 2;
            c.partition.maintenance_interval = std::chrono::hours(1);
            broker::BrokerRecovery recovery;
            auto broker = broker::Broker::open(c, system_clock(), recovery);
            ASSERT_TRUE(broker.ok()) << broker.error().to_string();
            broker_ = std::move(broker).value();
            broker_->start();
        }
        auto server = server::Server::create(config, *broker_, security);
        ASSERT_TRUE(server.ok()) << server.error().to_string();
        server_ = std::move(server).value();
        server_->start();
    }

    void TearDown() override {
        if (server_) {
            server_->stop();
        }
        if (broker_) {
            broker_->shutdown();
        }
    }

    [[nodiscard]] std::unique_ptr<TestClient> connect() {
        auto client = TestClient::connect(server_->port());
        EXPECT_TRUE(client.ok()) << client.error().to_string();
        return client.ok() ? std::move(client).value() : nullptr;
    }

    // A connection that has completed Hello.
    [[nodiscard]] std::unique_ptr<TestClient> open_session() {
        std::unique_ptr<TestClient> client = connect();
        if (!client) {
            return nullptr;
        }
        const Result<protocol::HelloResponse> hello = client->hello();
        EXPECT_TRUE(hello.ok()) << hello.error().to_string();
        return hello.ok() ? std::move(client) : nullptr;
    }

    void create_topic(const std::string& name, std::uint32_t partitions = 1) {
        std::unique_ptr<TestClient> client = open_session();
        ASSERT_TRUE(client);
        const auto created = client->call(
            protocol::CreateTopicRequest{.name = name, .partitions = partitions, .config = {}});
        ASSERT_TRUE(created.ok()) << created.error().to_string();
    }

    // Polls `condition` until it holds; false if `timeout` passes first.
    [[nodiscard]] static bool eventually(const std::function<bool()>& condition,
                                         std::chrono::milliseconds timeout = kWireTimeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!condition()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return true;
    }

    TempDir tmp_;
    std::unique_ptr<broker::Broker> broker_;
    std::unique_ptr<server::Server> server_;
};

}  // namespace rivet::test
