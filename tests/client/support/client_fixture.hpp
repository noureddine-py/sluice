#pragma once

// The integration ServerFixture (a real broker and server on 127.0.0.1)
// extended for SDK tests: client options pointing at it, and a restart that
// reopens the same data directory on the same port, as a real restart of
// rivetd would.

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/types.hpp>

#include "integration/support/server_fixture.hpp"
#include "security/acl.hpp"
#include "security/credentials.hpp"
#include "security/token.hpp"
#include "server/access_control.hpp"

namespace rivet::test {

class ClientFixture : public ServerFixture {
  protected:
    void SetUp() override {
        start_server(sdk_server_config());
        ASSERT_TRUE(server_);
        port_ = server_->port();
    }

    // The fixture's server configuration. It used to shorten idle_timeout to
    // hide a Server::stop() hang, fixed in bae840b; the default now applies,
    // so these tests also guard that fix.
    [[nodiscard]] static server::ServerConfig sdk_server_config() { return test_config(); }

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

    // Replaces the open server with one that requires a token and enforces
    // `acl` (security/acl.hpp syntax). Each of `principals` gets a fresh
    // token in tokens_. The broker and its data stay; port_ follows.
    void secure_server(std::string_view acl, const std::vector<std::string>& principals,
                       server::ServerConfig config = sdk_server_config()) {
        if (server_) {
            server_->stop();
            server_.reset();
        }
        std::string credentials;
        for (const std::string& principal : principals) {
            tokens_[principal] = security::generate_token().value();
            credentials +=
                "[" + principal + "]\ntoken_sha256 = \""
                + security::to_hex(security::sha256(as_bytes(tokens_[principal])).value()) + "\"\n";
        }
        authenticator_ = std::make_unique<server::TokenAuthenticator>(
            security::CredentialSet::parse(credentials).value(), system_clock());
        authorizer_ = std::make_unique<server::AclAuthorizer>(security::AclSet::parse(acl).value());
        start_server(config,
                     {.authenticator = authenticator_.get(), .authorizer = authorizer_.get()});
        ASSERT_TRUE(server_);
        port_ = server_->port();
    }

    // options() authenticated as `principal` of secure_server().
    [[nodiscard]] ClientOptions options_as(const std::string& principal) const {
        ClientOptions o = options();
        o.token = tokens_.at(principal);
        return o;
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
    // secure_server(); destroyed after TearDown() has stopped the server.
    std::map<std::string, std::string> tokens_;
    std::unique_ptr<server::TokenAuthenticator> authenticator_;
    std::unique_ptr<server::AclAuthorizer> authorizer_;
};

}  // namespace rivet::test
