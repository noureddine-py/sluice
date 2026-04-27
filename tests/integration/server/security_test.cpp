// Authentication, authorization and per-principal quotas over the wire.

#include <chrono>
#include <map>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "integration/support/server_fixture.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/producer_messages.hpp"
#include "protocol/status_messages.hpp"
#include "record/batch_format.hpp"
#include "security/token.hpp"
#include "server/quota_policy.hpp"
#include "support/batches.hpp"

namespace rivet::test {
namespace {

using namespace std::chrono_literals;
using protocol::MessageType;

constexpr std::string_view kAcl = R"(
[admin]
topic_create = "*"
topic_delete = "*"
cluster = "status, list_topics"

[producer]
topic_publish = "orders, orders-*"
cluster = "list_topics"

[consumer]
topic_consume = "orders"
group_consume = "billing"
group_commit = "billing"
)";

class SecurityTest : public ServerFixture {
  protected:
    // Principals with a fresh token each; "nobody" has a credential but no
    // grants, "expired" a credential past its expiry.
    void start_secure_server(server::ServerConfig config = test_config()) {
        std::string credentials;
        for (const std::string_view name : {"admin", "producer", "consumer", "nobody", "expired"}) {
            const std::string principal(name);
            tokens_[principal] = security::generate_token().value();
            credentials +=
                "[" + principal + "]\ntoken_sha256 = \""
                + security::to_hex(security::sha256(as_bytes(tokens_[principal])).value()) + "\"\n";
            if (principal == "expired") {
                credentials += "expires_at = \"2001-01-01T00:00:00Z\"\n";
            }
        }
        authenticator_ = std::make_unique<server::TokenAuthenticator>(
            security::CredentialSet::parse(credentials).value(), system_clock());
        authorizer_ =
            std::make_unique<server::AclAuthorizer>(security::AclSet::parse(kAcl).value());
        start_server(config,
                     {.authenticator = authenticator_.get(), .authorizer = authorizer_.get()});
    }

    Result<protocol::AuthenticateResponse> authenticate(TestClient& client,
                                                        const std::string& token) {
        return client.call(
            protocol::AuthenticateRequest{.mechanism = "token", .credential = to_bytes(token)});
    }

    // A session authenticated as `principal`.
    std::unique_ptr<TestClient> session_as(const std::string& principal) {
        std::unique_ptr<TestClient> client = open_session();
        if (!client) {
            return nullptr;
        }
        const auto authenticated = authenticate(*client, tokens_.at(principal));
        EXPECT_TRUE(authenticated.ok()) << principal << ": " << authenticated.error().to_string();
        return authenticated.ok() ? std::move(client) : nullptr;
    }

    std::map<std::string, std::string> tokens_;
    std::unique_ptr<server::TokenAuthenticator> authenticator_;
    std::unique_ptr<server::AclAuthorizer> authorizer_;
};

TEST_F(SecurityTest, AValidTokenAuthenticatesItsPrincipal) {
    start_secure_server();
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    // Nothing but Hello and Authenticate before authenticating.
    EXPECT_EQ(client->call(protocol::ServerStatusRequest{}).code(), ErrorCode::unauthenticated);
    const auto authenticated = authenticate(*client, tokens_["admin"]);
    ASSERT_TRUE(authenticated.ok()) << authenticated.error().to_string();
    EXPECT_EQ(authenticated->principal, "admin");
    EXPECT_TRUE(client->call(protocol::ServerStatusRequest{}).ok());
    // One identity per connection.
    EXPECT_EQ(authenticate(*client, tokens_["producer"]).code(), ErrorCode::invalid_argument);
}

TEST_F(SecurityTest, BadCredentialsAreRejectedAndTheConnectionKept) {
    start_secure_server();
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    const auto wrong = authenticate(*client, security::generate_token().value());
    EXPECT_EQ(wrong.code(), ErrorCode::unauthenticated);
    EXPECT_EQ(client
                  ->call(protocol::AuthenticateRequest{.mechanism = "password",
                                                       .credential = to_bytes(tokens_["admin"])})
                  .code(),
              ErrorCode::unsupported);
    const auto expired = authenticate(*client, tokens_["expired"]);
    ASSERT_EQ(expired.code(), ErrorCode::unauthenticated);
    EXPECT_EQ(expired.error().message(), "credential expired");
    // Still usable once a valid token arrives.
    EXPECT_TRUE(authenticate(*client, tokens_["admin"]).ok());
}

TEST_F(SecurityTest, RepeatedFailuresCloseTheConnection) {
    server::ServerConfig config = test_config();
    config.max_authentication_failures = 3;
    start_secure_server(config);
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_EQ(authenticate(*client, "rvt_guess").code(), ErrorCode::unauthenticated);
    }
    ASSERT_TRUE(client
                    ->send(protocol::AuthenticateRequest{.mechanism = "token",
                                                         .credential = to_bytes("rvt_guess")},
                           client->next_id())
                    .ok());
    const auto frames = client->read_until_closed();
    ASSERT_TRUE(frames.ok()) << frames.error().to_string();
    ASSERT_EQ(frames->size(), 2U);  // the third answer, then Goodbye
    EXPECT_EQ(status_of((*frames)[0]).code(), ErrorCode::unauthenticated);
    EXPECT_EQ((*frames)[1].header.type, MessageType::goodbye);
    EXPECT_EQ(status_of((*frames)[1]).code(), ErrorCode::unauthenticated);
}

TEST_F(SecurityTest, AclsGrantEachOperationOnTheNamedResources) {
    start_secure_server();
    std::unique_ptr<TestClient> admin = session_as("admin");
    std::unique_ptr<TestClient> producer = session_as("producer");
    std::unique_ptr<TestClient> consumer = session_as("consumer");
    std::unique_ptr<TestClient> nobody = session_as("nobody");
    ASSERT_TRUE(admin && producer && consumer && nobody);

    // Administration.
    for (const std::string name : {"orders", "orders-eu", "secret"}) {
        ASSERT_TRUE(admin->call(protocol::CreateTopicRequest{.name = name, .partitions = 1}).ok());
    }
    EXPECT_EQ(
        producer->call(protocol::CreateTopicRequest{.name = "orders-us", .partitions = 1}).code(),
        ErrorCode::permission_denied);
    EXPECT_EQ(producer->call(protocol::DeleteTopicRequest{.name = "orders"}).code(),
              ErrorCode::permission_denied);
    EXPECT_EQ(nobody->call(protocol::ServerStatusRequest{}).code(), ErrorCode::permission_denied);
    EXPECT_TRUE(admin->call(protocol::ServerStatusRequest{}).ok());

    // Publishing: exact names and prefixes.
    const Bytes batch = make_batch(0, {"x"});
    const auto publish = [&](TestClient& client, const std::string& topic) {
        return client.call(protocol::PublishRequest{.topic = topic, .partition = 0, .batch = batch})
            .code();
    };
    EXPECT_EQ(publish(*producer, "orders"), ErrorCode::ok);
    EXPECT_EQ(publish(*producer, "orders-eu"), ErrorCode::ok);
    EXPECT_EQ(publish(*producer, "secret"), ErrorCode::permission_denied);
    EXPECT_EQ(publish(*consumer, "orders"), ErrorCode::permission_denied);

    // Consuming.
    EXPECT_TRUE(consumer->fetch({.topic = "orders", .partition = 0, .max_bytes = 1U << 20U}).ok());
    EXPECT_EQ(consumer->fetch({.topic = "secret", .partition = 0, .max_bytes = 1}).code(),
              ErrorCode::permission_denied);
    EXPECT_EQ(producer->fetch({.topic = "orders", .partition = 0, .max_bytes = 1}).code(),
              ErrorCode::permission_denied);

    // Deduplicating producers need publish rights somewhere.
    EXPECT_TRUE(producer->call(protocol::InitProducerRequest{}).ok());
    EXPECT_EQ(consumer->call(protocol::InitProducerRequest{}).code(), ErrorCode::permission_denied);

    // Groups.
    const auto joined = consumer->call(protocol::JoinGroupRequest{
        .group = "billing", .member_id = {}, .session_timeout_ms = 30'000, .topics = {"orders"}});
    ASSERT_TRUE(joined.ok()) << joined.error().to_string();
    EXPECT_TRUE(consumer
                    ->call(protocol::CommitOffsetsRequest{
                        .group = "billing",
                        .member_id = joined->member_id,
                        .generation = joined->generation,
                        .entries = {{.topic = "orders", .partition = 0, .offset = 1}}})
                    .ok());
    EXPECT_EQ(consumer
                  ->call(protocol::JoinGroupRequest{.group = "billing",
                                                    .member_id = {},
                                                    .session_timeout_ms = 30'000,
                                                    .topics = {"secret"}})
                  .code(),
              ErrorCode::permission_denied);
    EXPECT_EQ(producer
                  ->call(protocol::JoinGroupRequest{.group = "billing",
                                                    .member_id = {},
                                                    .session_timeout_ms = 30'000,
                                                    .topics = {"orders"}})
                  .code(),
              ErrorCode::permission_denied);
}

TEST_F(SecurityTest, ATopicThePrincipalMayNotDescribeLooksTheSameWhetherOrNotItExists) {
    start_secure_server();
    std::unique_ptr<TestClient> admin = session_as("admin");
    std::unique_ptr<TestClient> producer = session_as("producer");
    ASSERT_TRUE(admin && producer);
    for (const std::string name : {"orders", "secret"}) {
        ASSERT_TRUE(admin->call(protocol::CreateTopicRequest{.name = name, .partitions = 1}).ok());
    }
    const auto existing = producer->call(protocol::DescribeTopicRequest{.name = "secret"});
    const auto missing = producer->call(protocol::DescribeTopicRequest{.name = "no-such-topic"});
    EXPECT_EQ(existing.code(), ErrorCode::permission_denied);
    EXPECT_EQ(missing.code(), ErrorCode::permission_denied);
    // Allowed to describe what it may publish to, including a missing name.
    EXPECT_TRUE(producer->call(protocol::DescribeTopicRequest{.name = "orders"}).ok());
    EXPECT_EQ(producer->call(protocol::DescribeTopicRequest{.name = "orders-none"}).code(),
              ErrorCode::unknown_topic);

    // Listing shows only what the principal may describe.
    const auto listed = producer->call(protocol::ListTopicsRequest{});
    ASSERT_TRUE(listed.ok()) << listed.error().to_string();
    ASSERT_EQ(listed->topics.size(), 1U);
    EXPECT_EQ(listed->topics[0].name, "orders");
}

TEST_F(SecurityTest, AnOverQuotaPublishWaitsThenIsThrottled) {
    server::ServerConfig config = test_config();
    // 100 KiB/s, so every 100 ms a publish spends acknowledging (an fsync on
    // a loaded machine) refills 10 KiB. The sizes below keep each outcome
    // clear of the bound by at least 250 ms of such refill.
    config.quotas.publish_bytes_per_second = 100U << 10U;
    config.quotas.publish_burst_bytes = 100U << 10U;
    config.quotas.max_publish_delay = 600ms;
    start_server(config);  // development mode: the quota applies to "anonymous"
    create_topic("metered");
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    const auto timed_publish = [&](std::size_t value_bytes) {
        const Bytes batch = make_batch(0, {std::string(value_bytes, 'q')});
        const auto started = std::chrono::steady_clock::now();
        const auto ack = client->call(
            protocol::PublishRequest{.topic = "metered", .partition = 0, .batch = batch});
        return std::pair{ack.code(), std::chrono::steady_clock::now() - started};
    };
    // Within the burst: immediate.
    const auto [first, first_took] = timed_publish(90U << 10U);
    EXPECT_EQ(first, ErrorCode::ok);
    EXPECT_LT(first_took, 300ms);
    // About 400 ms of tokens short (less whatever refilled meanwhile): within
    // the bound, so delayed, then accepted.
    const auto [second, second_took] = timed_publish(50U << 10U);
    EXPECT_EQ(second, ErrorCode::ok);
    EXPECT_GE(second_took, 150ms);
    // About a second short with the bucket empty: beyond the bound even after
    // a slow acknowledgement, so refused at once.
    const auto [third, third_took] = timed_publish(99U << 10U);
    EXPECT_EQ(third, ErrorCode::throttled);
    EXPECT_LT(third_took, 300ms);

    const auto fetched =
        client->fetch({.topic = "metered", .partition = 0, .offset = 0, .max_bytes = 1U << 20U});
    ASSERT_TRUE(fetched.ok());
    EXPECT_EQ(fetched->high_watermark, 2U) << "the throttled publish was not applied";
}

server::QuotaPolicy quota_policy(std::string_view text) {
    Result<server::QuotaPolicy> policy = server::QuotaPolicy::parse(text);
    EXPECT_TRUE(policy.ok()) << policy.error().to_string();
    return policy.ok() ? std::move(policy).value() : server::QuotaPolicy{};
}

TEST_F(SecurityTest, ATopicQuotaHoldsEveryPrincipalAndSparesOtherTopics) {
    server::ServerConfig config = test_config();
    config.quotas.policy = quota_policy("topic metered publish 100KiB\n");
    config.quotas.max_publish_delay = 600ms;
    start_server(config);
    create_topic("metered");
    create_topic("free");
    std::unique_ptr<TestClient> first = open_session();
    std::unique_ptr<TestClient> second = open_session();
    ASSERT_TRUE(first && second);
    const auto publish = [](TestClient& client, const std::string& topic, std::size_t bytes) {
        const Bytes batch = make_batch(0, {std::string(bytes, 'q')});
        const auto started = std::chrono::steady_clock::now();
        const auto ack =
            client.call(protocol::PublishRequest{.topic = topic, .partition = 0, .batch = batch});
        return std::pair{ack.code(), std::chrono::steady_clock::now() - started};
    };
    EXPECT_EQ(publish(*first, "metered", 90U << 10U).first, ErrorCode::ok);
    // Another connection shares the topic's bucket: about 0.8 s short, beyond
    // the 600 ms bound even after a slow acknowledgement refilled some.
    const auto [refused, refused_took] = publish(*second, "metered", 99U << 10U);
    EXPECT_EQ(refused, ErrorCode::throttled);
    EXPECT_LT(refused_took, 300ms);
    // Other topics are not limited.
    const auto [free, free_took] = publish(*second, "free", 1U << 20U);
    EXPECT_EQ(free, ErrorCode::ok);
    EXPECT_LT(free_took, 2s);
    EXPECT_EQ(server_->quota_stats().publishes_throttled_by_topic, 1U);
}

TEST_F(SecurityTest, APublishThePrincipalMayNotMakeSpendsNoQuota) {
    server::ServerConfig config = test_config();
    config.quotas.policy = quota_policy("topic orders publish 100KiB\n");
    config.quotas.max_publish_delay = 0ms;  // anything over the bucket is refused
    start_secure_server(config);
    {
        std::unique_ptr<TestClient> admin = session_as("admin");
        ASSERT_TRUE(admin);
        ASSERT_TRUE(admin
                        ->call(protocol::CreateTopicRequest{
                            .name = "orders", .partitions = 1, .config = {}})
                        .ok());
    }
    // Quotas are charged after authorization: denied publishes, however
    // many, leave the topic's bucket alone.
    std::unique_ptr<TestClient> intruder = session_as("nobody");
    ASSERT_TRUE(intruder);
    const Bytes big = make_batch(0, {std::string(90U << 10U, 'x')});
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(
            intruder
                ->call(protocol::PublishRequest{.topic = "orders", .partition = 0, .batch = big})
                .code(),
            ErrorCode::permission_denied);
    }
    std::unique_ptr<TestClient> producer = session_as("producer");
    ASSERT_TRUE(producer);
    const auto ack =
        producer->call(protocol::PublishRequest{.topic = "orders", .partition = 0, .batch = big});
    EXPECT_TRUE(ack.ok()) << ack.error().to_string();
    EXPECT_EQ(server_->quota_stats().publishes_throttled_by_topic, 0U);
}

TEST_F(SecurityTest, AFetchQuotaSlowsAConsumerWithoutFailingIt) {
    server::ServerConfig config = test_config();
    // 64 KiB bucket refilled at 256 KiB/s: after the first batch, each
    // 64 KiB batch waits about 250 ms for its tokens.
    config.quotas.policy = quota_policy("topic metered fetch 256KiB burst 64KiB\n");
    config.quotas.max_fetch_delay = 1s;
    start_server(config);
    create_topic("metered");
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    constexpr std::uint64_t kBatches = 8;
    for (std::uint64_t i = 0; i < kBatches; ++i) {
        const Bytes batch = make_batch(0, {std::string(64U << 10U, static_cast<char>('a' + i))});
        ASSERT_TRUE(
            client
                ->call(protocol::PublishRequest{.topic = "metered", .partition = 0, .batch = batch})
                .ok());
    }
    const auto started = std::chrono::steady_clock::now();
    std::uint64_t offset = 0;
    int fetches = 0;
    while (offset < kBatches) {
        const auto fetched = client->fetch(
            {.topic = "metered", .partition = 0, .offset = offset, .max_bytes = 4U << 20U});
        ASSERT_TRUE(fetched.ok()) << fetched.error().to_string();
        ++fetches;
        ByteSpan rest(fetched->batches);
        ASSERT_FALSE(rest.empty()) << "a fetch always returns its first batch";
        while (!rest.empty()) {
            const auto header =
                record::decode_batch_header(rest, 8U << 20U, ErrorCode::protocol_error);
            ASSERT_TRUE(header.ok()) << header.error().to_string();
            offset = header->next_offset();
            rest = rest.subspan(header->batch_length);
        }
    }
    const auto took = std::chrono::steady_clock::now() - started;
    // Without the quota one fetch takes everything at once. With it, seven
    // of the eight batches wait for about 64 KiB of tokens each.
    EXPECT_GE(fetches, 7);
    EXPECT_GE(took, 1200ms);
    const server::QuotaStats stats = server_->quota_stats();
    EXPECT_GE(stats.fetches_delayed, 6U);
    EXPECT_GE(stats.fetches_cut, 7U);
}

TEST_F(SecurityTest, AddingPartitionsNeedsTopicAlter) {
    start_secure_server();
    {
        std::unique_ptr<TestClient> admin = session_as("admin");
        ASSERT_TRUE(admin);
        ASSERT_TRUE(admin
                        ->call(protocol::CreateTopicRequest{
                            .name = "orders", .partitions = 1, .config = {}})
                        .ok());
        // topic_create and topic_delete do not include topic_alter.
        EXPECT_EQ(admin->call(protocol::CreatePartitionsRequest{.name = "orders", .partitions = 2})
                      .code(),
                  ErrorCode::permission_denied);
    }
    std::unique_ptr<TestClient> producer = session_as("producer");
    ASSERT_TRUE(producer);
    EXPECT_EQ(
        producer->call(protocol::CreatePartitionsRequest{.name = "orders", .partitions = 2}).code(),
        ErrorCode::permission_denied);
    EXPECT_EQ(broker_->describe_topic("orders")->partitions.size(), 1U) << "nothing was added";
}

TEST_F(SecurityTest, APrincipalIsLimitedInConnections) {
    server::ServerConfig config = test_config();
    config.quotas.max_connections_per_principal = 2;
    start_secure_server(config);
    std::unique_ptr<TestClient> first = session_as("producer");
    std::unique_ptr<TestClient> second = session_as("producer");
    ASSERT_TRUE(first && second);

    std::unique_ptr<TestClient> third = open_session();
    ASSERT_TRUE(third);
    EXPECT_EQ(authenticate(*third, tokens_["producer"]).code(), ErrorCode::resource_exhausted);
    const auto rest = third->read_until_closed();
    ASSERT_TRUE(rest.ok());
    // Other principals are unaffected.
    EXPECT_TRUE(session_as("admin"));

    // A connection that leaves frees its slot.
    first->close();
    EXPECT_TRUE(eventually([&] {
        std::unique_ptr<TestClient> again = open_session();
        return again && authenticate(*again, tokens_["producer"]).ok();
    }));
}

}  // namespace
}  // namespace rivet::test
