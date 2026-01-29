// Deadlines, reconnection and the failure categories of delivery.md
// section 6, on real sockets: an unused port, a listener that never answers,
// a server restarted on the same data directory, and a proxy that loses
// answers or cuts connections at a chosen moment.

#include <chrono>
#include <future>
#include <string>
#include <thread>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>

#include "base/bytes.hpp"
#include "client/support/client_fixture.hpp"
#include "client/support/fault_proxy.hpp"
#include "server/access_control.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;
using ::testing::HasSubstr;

using Clock = std::chrono::steady_clock;

class ClientFailureTest : public ClientFixture {};

// A port nothing listens on: bound, then released.
std::uint16_t unused_port() {
    asio::io_context io;
    asio::ip::tcp::acceptor probe(io, {asio::ip::make_address("127.0.0.1"), 0});
    return probe.local_endpoint().port();
}

TEST_F(ClientFailureTest, ConnectToAnUnusedPortFailsWithinTheDeadline) {
    ClientOptions o = options(unused_port());
    o.connect_timeout = milliseconds(500);
    const auto start = Clock::now();
    const Result<Client> client = Client::connect(o);
    const auto elapsed = Clock::now() - start;
    ASSERT_FALSE(client.ok());
    EXPECT_EQ(client.code(), ErrorCode::unavailable) << client.error().to_string();
    EXPECT_THAT(client.error().message(), HasSubstr("refused"));
    EXPECT_LT(elapsed, seconds(3));
}

TEST_F(ClientFailureTest, ConnectToAListenerThatNeverAnswersTimesOut) {
    // The kernel completes the TCP handshake into the backlog; nothing ever
    // reads the Hello.
    asio::io_context io;
    asio::ip::tcp::acceptor silent(io, {asio::ip::make_address("127.0.0.1"), 0});
    ClientOptions o = options(silent.local_endpoint().port());
    o.connect_timeout = milliseconds(300);
    const auto start = Clock::now();
    const Result<Client> client = Client::connect(o);
    const auto elapsed = Clock::now() - start;
    ASSERT_FALSE(client.ok());
    EXPECT_EQ(client.code(), ErrorCode::timed_out) << client.error().to_string();
    EXPECT_THAT(client.error().message(), HasSubstr("Hello"));
    EXPECT_GE(elapsed, milliseconds(250));
    EXPECT_LT(elapsed, seconds(3));
}

TEST_F(ClientFailureTest, RequestDeadlineEndsAParkedLongPoll) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("parked", 1).ok());
    const auto start = Clock::now();
    const Result<FetchResult> fetched =
        client.fetch("parked", 0, 0, FetchOptions{.max_wait = seconds(2)}, milliseconds(300));
    const auto elapsed = Clock::now() - start;
    EXPECT_EQ(fetched.code(), ErrorCode::timed_out) << fetched.error().to_string();
    EXPECT_GE(elapsed, milliseconds(250));
    EXPECT_LT(elapsed, milliseconds(1'500));
    // The abandoned request keeps its slot until the server answers it, and
    // the connection stays usable meanwhile.
    EXPECT_EQ(client.stats().in_flight_requests, 1U);
    ASSERT_TRUE(client.describe_topic("parked").ok());
    ASSERT_TRUE(eventually([&] { return client.stats().in_flight_requests == 0; }, seconds(5)));
    ASSERT_TRUE(client.describe_topic("parked").ok());
    EXPECT_EQ(client.stats().connections, 1U);
}

TEST_F(ClientFailureTest, ReconnectsAfterTheServerRestarts) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("durable", 1).ok());
    ASSERT_TRUE(client.publish("durable", 0, records_of({"before"})).ok());
    restart_server();
    const Result<TopicInfo> info = client.describe_topic("durable");
    ASSERT_TRUE(info.ok()) << info.error().to_string();
    EXPECT_EQ(info->partitions[0].high_watermark, 1U);
    const Result<PublishResult> after = client.publish("durable", 0, records_of({"after"}));
    ASSERT_TRUE(after.ok()) << after.error().to_string();
    EXPECT_EQ(after->base_offset, 1U);
    EXPECT_EQ(client.stats().connections, 2U);
}

TEST_F(ClientFailureTest, UnsentPublishIsRetriedWithinItsDeadline) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("retry", 1).ok());
    stop_server();
    std::thread restarter([this] {
        std::this_thread::sleep_for(milliseconds(300));
        start_server_again();
    });
    const Result<PublishResult> published =
        client.publish("retry", 0, records_of({"once"}), seconds(10));
    restarter.join();
    ASSERT_TRUE(published.ok()) << published.error().to_string();
    EXPECT_EQ(published->base_offset, 0U);
    EXPECT_GE(client.stats().connect_failures, 1U);
    EXPECT_EQ(high_watermark("retry"), 1U);
}

TEST_F(ClientFailureTest, ServerDownUntilTheDeadlineMeansNotSentOrTimedOut) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("down", 1).ok());
    stop_server();
    const Result<PublishResult> published =
        client.publish("down", 0, records_of({"lost"}), milliseconds(300));
    EXPECT_EQ(published.code(), ErrorCode::not_sent) << published.error().to_string();
    EXPECT_THAT(published.error().message(), HasSubstr("not connected"));
    EXPECT_EQ(client.create_topic("other", 1, {}, milliseconds(200)).code(), ErrorCode::not_sent);
    // A request that changes nothing reports the deadline itself.
    EXPECT_EQ(client.describe_topic("down", milliseconds(200)).code(), ErrorCode::timed_out);
    EXPECT_FALSE(client.stats().connected);
}

TEST_F(ClientFailureTest, LostConnectionAfterSendIsOutcomeUnknownAndNeverRetried) {
    Client direct = connect_client(options());
    ASSERT_TRUE(direct.create_topic("unknown", 1).ok());
    FaultProxy proxy(port_);
    Client client = connect_client(options(proxy.port()));
    proxy.drop_responses(true);
    std::future<Result<PublishResult>> pending = std::async(std::launch::async, [&] {
        return client.publish("unknown", 0, records_of({"maybe"}), seconds(10));
    });
    // The server has appended the batch; its answer is lost on the way back.
    ASSERT_TRUE(eventually([&] { return high_watermark("unknown") == 1; }));
    proxy.sever();
    const Result<PublishResult> published = pending.get();
    EXPECT_EQ(published.code(), ErrorCode::outcome_unknown) << published.error().to_string();
    EXPECT_THAT(published.error().message(), HasSubstr("after the request was sent"));
    // No automatic retry: the record is stored exactly once.
    std::this_thread::sleep_for(milliseconds(300));
    EXPECT_EQ(high_watermark("unknown"), 1U);
    // The next request reconnects through the proxy.
    const Result<PublishResult> next = client.publish("unknown", 0, records_of({"next"}));
    ASSERT_TRUE(next.ok()) << next.error().to_string();
    EXPECT_EQ(next->base_offset, 1U);
    EXPECT_EQ(client.stats().connections, 2U);
}

TEST_F(ClientFailureTest, DeadlineAfterSendIsOutcomeUnknown) {
    Client direct = connect_client(options());
    ASSERT_TRUE(direct.create_topic("late", 1).ok());
    FaultProxy proxy(port_);
    Client client = connect_client(options(proxy.port()));
    proxy.drop_responses(true);
    const Result<PublishResult> published =
        client.publish("late", 0, records_of({"stored"}), milliseconds(500));
    EXPECT_EQ(published.code(), ErrorCode::outcome_unknown) << published.error().to_string();
    EXPECT_THAT(published.error().message(), HasSubstr("deadline passed after"));
    // It was in fact stored: that is why the outcome is unknown, not failed.
    EXPECT_EQ(high_watermark("late"), 1U);
}

TEST_F(ClientFailureTest, ReadsAreResentAfterALostConnection) {
    Client direct = connect_client(options());
    ASSERT_TRUE(direct.create_topic("reads", 1).ok());
    FaultProxy proxy(port_);
    Client client = connect_client(options(proxy.port()));
    const std::size_t baseline = proxy.bytes_to_server();
    proxy.drop_responses(true);
    std::future<Result<TopicInfo>> pending =
        std::async(std::launch::async, [&] { return client.describe_topic("reads", seconds(10)); });
    ASSERT_TRUE(eventually([&] { return proxy.bytes_to_server() > baseline; }));
    proxy.sever();
    const Result<TopicInfo> described = pending.get();
    ASSERT_TRUE(described.ok()) << described.error().to_string();
    EXPECT_EQ(described->name, "reads");
    EXPECT_EQ(client.stats().connections, 2U);
}

TEST_F(ClientFailureTest, OrderlyServerShutdownAnswersAParkedLongPoll) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("closing", 1).ok());
    std::future<Result<FetchResult>> pending = std::async(std::launch::async, [&] {
        return client.fetch("closing", 0, 0, FetchOptions{.max_wait = seconds(20)});
    });
    ASSERT_TRUE(eventually([&] { return client.stats().in_flight_requests == 1; }));
    const auto start = Clock::now();
    stop_server();
    const Result<FetchResult> fetched = pending.get();
    // The server ends the long poll and answers it before its Goodbye.
    EXPECT_EQ(fetched.code(), ErrorCode::unavailable) << fetched.error().to_string();
    EXPECT_LT(Clock::now() - start, seconds(5));
}

TEST_F(ClientFailureTest, CloseCancelsOutstandingCalls) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("cancel", 1).ok());
    std::future<Result<FetchResult>> poll = std::async(std::launch::async, [&] {
        return client.fetch("cancel", 0, 0, FetchOptions{.max_wait = seconds(20)});
    });
    ASSERT_TRUE(eventually([&] { return client.stats().in_flight_requests == 1; }));
    const auto start = Clock::now();
    client.close();
    const Result<FetchResult> fetched = poll.get();
    EXPECT_EQ(fetched.code(), ErrorCode::cancelled) << fetched.error().to_string();
    EXPECT_LT(Clock::now() - start, seconds(2));
    EXPECT_TRUE(client.closed());
    // Later calls fail at once.
    EXPECT_EQ(client.publish("cancel", 0, records_of({"x"})).code(), ErrorCode::not_sent);
    EXPECT_EQ(client.describe_topic("cancel").code(), ErrorCode::cancelled);
    client.close();  // idempotent
}

TEST_F(ClientFailureTest, CloseFailsAnUnsentPublishWithNotSent) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("unsent", 1).ok());
    stop_server();
    std::future<Result<PublishResult>> pending = std::async(std::launch::async, [&] {
        return client.publish("unsent", 0, records_of({"x"}), seconds(20));
    });
    ASSERT_TRUE(eventually([&] { return client.stats().pending_requests == 1; }));
    client.close();
    const Result<PublishResult> published = pending.get();
    EXPECT_EQ(published.code(), ErrorCode::not_sent) << published.error().to_string();
    EXPECT_THAT(published.error().message(), HasSubstr("closed before the request was sent"));
}

TEST_F(ClientFailureTest, CloseFailsASentPublishWithOutcomeUnknown) {
    Client direct = connect_client(options());
    ASSERT_TRUE(direct.create_topic("sent", 1).ok());
    FaultProxy proxy(port_);
    Client client = connect_client(options(proxy.port()));
    proxy.drop_responses(true);
    std::future<Result<PublishResult>> pending = std::async(std::launch::async, [&] {
        return client.publish("sent", 0, records_of({"x"}), seconds(20));
    });
    ASSERT_TRUE(eventually([&] { return high_watermark("sent") == 1; }));
    client.close();
    const Result<PublishResult> published = pending.get();
    EXPECT_EQ(published.code(), ErrorCode::outcome_unknown) << published.error().to_string();
    EXPECT_THAT(published.error().message(), HasSubstr("closed after the request was sent"));
}

TEST_F(ClientFailureTest, MovedFromClientBehavesAsClosed) {
    Client client = connect_client(options());
    Client moved = std::move(client);
    // NOLINTNEXTLINE(bugprone-use-after-move): the moved-from state is what is tested.
    EXPECT_TRUE(client.closed());
    EXPECT_EQ(client.server_status().code(), ErrorCode::cancelled);
    EXPECT_TRUE(moved.server_status().ok());
}

// Accepts the token "s3cret" and nothing else.
class TokenAuthenticator final : public server::Authenticator {
  public:
    [[nodiscard]] bool required() const noexcept override { return true; }
    [[nodiscard]] Result<server::Principal> authenticate(std::string_view mechanism,
                                                         ByteSpan credential) const override {
        if (mechanism != "token") {
            return Error(ErrorCode::unsupported, "only the token mechanism is offered");
        }
        if (as_string_view(credential) != "s3cret") {
            return Error(ErrorCode::unauthenticated, "the credential was not accepted");
        }
        return server::Principal{.name = "alice"};
    }
};

TEST_F(ClientFailureTest, AuthenticatesWithAToken) {
    // Replace the fixture's open server with one that requires a token.
    server_->stop();
    server_.reset();
    const TokenAuthenticator authenticator;
    const server::AllowAll authorizer;
    auto secured = server::Server::create(
        sdk_server_config(), *broker_,
        server::ServerSecurity{.authenticator = &authenticator, .authorizer = &authorizer});
    ASSERT_TRUE(secured.ok()) << secured.error().to_string();
    server_ = std::move(secured).value();
    server_->start();

    ClientOptions o = options(server_->port());
    // Without a token the connection opens but every request is refused.
    Client anonymous = connect_client(o);
    EXPECT_EQ(anonymous.server_status().code(), ErrorCode::unauthenticated);
    // A wrong token is a definite answer: connect fails at once, no retry.
    o.token = "wrong";
    const auto start = Clock::now();
    const Result<Client> rejected = Client::connect(o);
    EXPECT_EQ(rejected.code(), ErrorCode::unauthenticated);
    EXPECT_THAT(rejected.error().message(), ::testing::Not(HasSubstr("wrong")));
    EXPECT_LT(Clock::now() - start, seconds(2));
    o.token = "s3cret";
    Client authenticated = connect_client(o);
    const Result<ServerStatus> status = authenticated.server_status();
    EXPECT_TRUE(status.ok()) << status.error().to_string();
    // The server refers to the authenticator and authorizer above.
    server_->stop();
    server_.reset();
}

}  // namespace
}  // namespace rivet::test
