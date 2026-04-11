#include "server/dispatcher.hpp"

#include <chrono>
#include <future>
#include <string>
#include <vector>

#include <asio/co_spawn.hpp>
#include <asio/use_future.hpp>
#include <gtest/gtest.h>

#include "protocol/envelope.hpp"
#include "protocol/hello.hpp"
#include "support/batches.hpp"
#include "support/temp_dir.hpp"

namespace rivet::server {
namespace {

using namespace std::chrono_literals;

constexpr std::uint32_t kClientLimit = 16U << 20U;

// Denies deletion of one topic, to show the hook is consulted.
class DenyDelete final : public Authorizer {
  public:
    [[nodiscard]] bool allows(const Principal& /*principal*/, security::ResourceKind kind,
                              std::string_view name, security::Operation operation) const override {
        return !(kind == security::ResourceKind::topic && operation == security::Operation::remove
                 && name == "protected");
    }
    [[nodiscard]] bool allows_any(const Principal& /*principal*/, security::ResourceKind /*kind*/,
                                  security::Operation /*operation*/) const override {
        return true;
    }
};

class DispatcherTest : public ::testing::Test {
  protected:
    test::TempDir tmp_;
    ServerConfig config_;
    DenyDelete authorizer_;
    QuotaManager quotas_{config_.quotas, system_clock()};
    std::unique_ptr<broker::Broker> broker_;
    std::unique_ptr<Dispatcher> dispatcher_;

    void SetUp() override {
        broker::BrokerConfig c;
        c.data_dir = tmp_ / "data";
        c.create_data_dir = true;
        c.storage_threads = 2;
        c.partition.maintenance_interval = 1h;
        broker::BrokerRecovery recovery;
        auto b = broker::Broker::open(c, system_clock(), recovery);
        ASSERT_TRUE(b.ok()) << b.error().to_string();
        broker_ = std::move(b).value();
        broker_->start();
        dispatcher_ = std::make_unique<Dispatcher>(*broker_, config_, authorizer_, quotas_);
    }

    void TearDown() override {
        dispatcher_.reset();
        if (broker_) {
            broker_->shutdown();
        }
    }

    // Encodes `request` as a client would, decodes it as the session does, runs
    // it and returns the response payload.
    template <typename Message>
    Bytes execute(const Message& message, std::uint32_t client_limit = kClientLimit) {
        Bytes payload;
        ByteWriter w(payload);
        message.encode(w);
        Result<Request> request = Dispatcher::decode(Message::kType, payload);
        EXPECT_TRUE(request.ok()) << request.error().to_string();
        const RequestContext context{.principal = anonymous_principal(),
                                     .client_max_payload = client_limit};
        return asio::co_spawn(broker_->blocking_executor(),
                              dispatcher_->execute(*request, payload, context), asio::use_future)
            .get();
    }

    // The decoded response body, or the error the server answered with.
    template <typename Message>
    Result<typename Message::Response> call(const Message& message,
                                            std::uint32_t client_limit = kClientLimit) {
        const Bytes payload = execute(message, client_limit);
        RIVET_ASSIGN_OR_RETURN(const protocol::ResponseEnvelope envelope,
                               protocol::decode_response_envelope(payload));
        RIVET_TRY(envelope.status);
        return Message::Response::decode(envelope.body);
    }

    protocol::TopicDescription create(const std::string& name, std::uint32_t partitions = 2,
                                      protocol::TopicConfigOverrides config = {}) {
        auto created = call(
            protocol::CreateTopicRequest{.name = name, .partitions = partitions, .config = config});
        EXPECT_TRUE(created.ok()) << created.error().to_string();
        return created.ok() ? std::move(created).value() : protocol::TopicDescription{};
    }
};

TEST_F(DispatcherTest, TopicLifecycle) {
    const protocol::TopicDescription created = create("orders", 3);
    EXPECT_EQ(created.name, "orders");
    EXPECT_EQ(created.partitions.size(), 3U);
    EXPECT_EQ(created.config.durability, protocol::Durability::fsync);

    const auto described = call(protocol::DescribeTopicRequest{.name = "orders"});
    ASSERT_TRUE(described.ok());
    EXPECT_EQ(*described, created);

    create("payments", 1);
    create("order-audit", 1);
    const auto all = call(protocol::ListTopicsRequest{});
    ASSERT_TRUE(all.ok());
    ASSERT_EQ(all->topics.size(), 3U);
    EXPECT_EQ(all->topics[0].name, "order-audit");
    EXPECT_FALSE(all->more);

    const auto page =
        call(protocol::ListTopicsRequest{.prefix = "order", .start_after = "order-audit"});
    ASSERT_TRUE(page.ok());
    ASSERT_EQ(page->topics.size(), 1U);
    EXPECT_EQ(page->topics[0].name, "orders");

    ASSERT_TRUE(call(protocol::DeleteTopicRequest{.name = "orders"}).ok());
    EXPECT_EQ(call(protocol::DescribeTopicRequest{.name = "orders"}).code(),
              ErrorCode::unknown_topic);
    EXPECT_EQ(call(protocol::DeleteTopicRequest{.name = "orders"}).code(),
              ErrorCode::unknown_topic);
}

TEST_F(DispatcherTest, OverridesBecomeTheEffectiveConfiguration) {
    const protocol::TopicDescription created =
        create("events", 1,
               {.durability = protocol::Durability::os_buffered,
                .retention_ms = protocol::kUnlimited,
                .max_batch_bytes = 1U << 20U});
    EXPECT_EQ(created.config.durability, protocol::Durability::os_buffered);
    EXPECT_EQ(created.config.retention_ms, protocol::kUnlimited);
    EXPECT_EQ(created.config.max_batch_bytes, 1U << 20U);
    // Fields left out take the server's defaults.
    EXPECT_EQ(created.config.segment_bytes, config_.topic_defaults.segment_bytes);
}

TEST_F(DispatcherTest, InvalidValuesFailTheRequestWithTheirContractCode) {
    EXPECT_EQ(call(protocol::CreateTopicRequest{.name = "bad name", .partitions = 1}).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(call(protocol::CreateTopicRequest{.name = "zero", .partitions = 0}).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(call(protocol::CreateTopicRequest{
                       .name = "tiny", .partitions = 1, .config = {.max_batch_bytes = 1}})
                  .code(),
              ErrorCode::invalid_argument);
}

TEST_F(DispatcherTest, PublishAcknowledgesTheTopicsLevelAndFetchReturnsTheRecords) {
    create("durable", 1);
    create("buffered", 1, {.durability = protocol::Durability::os_buffered});

    const Bytes batch = test::make_batch(0, {"a", "b", "c"});
    const auto durable =
        call(protocol::PublishRequest{.topic = "durable", .partition = 0, .batch = batch});
    ASSERT_TRUE(durable.ok()) << durable.error().to_string();
    EXPECT_EQ(durable->base_offset, 0U);
    EXPECT_EQ(durable->record_count, 3U);
    EXPECT_EQ(durable->ack_level, protocol::AckLevel::durable);

    const auto written =
        call(protocol::PublishRequest{.topic = "buffered", .partition = 0, .batch = batch});
    ASSERT_TRUE(written.ok());
    EXPECT_EQ(written->ack_level, protocol::AckLevel::written);

    const Bytes payload = execute(protocol::FetchRequest{
        .topic = "durable", .partition = 0, .offset = 0, .max_bytes = 1U << 20U});
    const auto envelope = protocol::decode_response_envelope(payload);
    ASSERT_TRUE(envelope.ok());
    ASSERT_TRUE(envelope->status.ok()) << envelope->status.error().to_string();
    const auto fetched = protocol::FetchResponse::decode(envelope->body);
    ASSERT_TRUE(fetched.ok());
    EXPECT_EQ(fetched->high_watermark, 3U);
    EXPECT_EQ(test::values_in(fetched->batches), (std::vector<std::string>{"a", "b", "c"}));
}

TEST_F(DispatcherTest, PublishHandsTheBrokerThePayloadItself) {
    create("t", 1);
    protocol::PublishRequest message{.topic = "t", .partition = 0, .batch = {}};
    const Bytes batch = test::make_batch(0, {"x"});
    message.batch = batch;
    Bytes payload;
    ByteWriter w(payload);
    message.encode(w);
    Result<Request> request = Dispatcher::decode(protocol::MessageType::publish, payload);
    ASSERT_TRUE(request.ok());
    const RequestContext context{.principal = anonymous_principal(),
                                 .client_max_payload = kClientLimit};
    const Bytes response =
        asio::co_spawn(broker_->blocking_executor(),
                       dispatcher_->execute(*request, payload, context), asio::use_future)
            .get();
    EXPECT_TRUE(protocol::decode_response_envelope(response)->status.ok());
    // The batch region was moved into the broker rather than copied.
    EXPECT_TRUE(payload.empty());
}

TEST_F(DispatcherTest, FetchRespectsTheClientsReceiveLimit) {
    create("t", 1);
    const Bytes batch = test::make_batch(0, {std::string(100'000, 'v')});
    ASSERT_TRUE(call(protocol::PublishRequest{.topic = "t", .partition = 0, .batch = batch}).ok());
    const auto fetched =
        call(protocol::FetchRequest{.topic = "t", .partition = 0, .offset = 0, .max_bytes = 1},
             protocol::kMinAdvertisedPayloadSize);
    EXPECT_EQ(fetched.code(), ErrorCode::record_too_large);
}

TEST_F(DispatcherTest, ListOffsetsAnswersEachQuery) {
    create("t", 1);
    ASSERT_TRUE(
        call(protocol::PublishRequest{
                 .topic = "t", .partition = 0, .batch = test::make_batch(0, {"a", "b"}, 500)})
            .ok());
    const auto earliest = call(protocol::ListOffsetsRequest{
        .topic = "t", .partition = 0, .query = protocol::OffsetQuery::earliest});
    const auto latest = call(protocol::ListOffsetsRequest{
        .topic = "t", .partition = 0, .query = protocol::OffsetQuery::latest});
    const auto late = call(protocol::ListOffsetsRequest{.topic = "t",
                                                        .partition = 0,
                                                        .query = protocol::OffsetQuery::timestamp,
                                                        .timestamp_ms = 10'000});
    ASSERT_TRUE(earliest.ok() && latest.ok() && late.ok());
    EXPECT_EQ(earliest->offset, 0U);
    EXPECT_EQ(latest->offset, 2U);
    EXPECT_EQ(late->offset, std::nullopt);
    EXPECT_EQ(call(protocol::ListOffsetsRequest{
                       .topic = "t", .partition = 9, .query = protocol::OffsetQuery::latest})
                  .code(),
              ErrorCode::unknown_partition);
}

TEST_F(DispatcherTest, ConsumerGroupRoundTrip) {
    create("invoices", 2);
    ASSERT_TRUE(call(protocol::PublishRequest{
                         .topic = "invoices", .partition = 0, .batch = test::make_batch(0, {"a"})})
                    .ok());
    const auto joined = call(protocol::JoinGroupRequest{
        .group = "billing", .member_id = {}, .session_timeout_ms = 10'000, .topics = {"invoices"}});
    ASSERT_TRUE(joined.ok()) << joined.error().to_string();
    ASSERT_EQ(joined->assignment.size(), 1U);
    EXPECT_EQ(joined->assignment[0].partitions, (std::vector<std::uint32_t>{0, 1}));

    ASSERT_TRUE(call(protocol::HeartbeatRequest{.group = "billing",
                                                .member_id = joined->member_id,
                                                .generation = joined->generation})
                    .ok());
    ASSERT_TRUE(
        call(protocol::CommitOffsetsRequest{
                 .group = "billing",
                 .member_id = joined->member_id,
                 .generation = joined->generation,
                 .entries = {{.topic = "invoices", .partition = 0, .offset = 1, .metadata = "m"}}})
            .ok());
    const auto committed = call(protocol::FetchCommittedOffsetsRequest{.group = "billing"});
    ASSERT_TRUE(committed.ok());
    ASSERT_EQ(committed->entries.size(), 1U);
    EXPECT_EQ(committed->entries[0].offset, 1U);
    EXPECT_EQ(committed->entries[0].metadata, "m");

    // A stale generation is fenced off.
    EXPECT_EQ(call(protocol::CommitOffsetsRequest{
                       .group = "billing",
                       .member_id = joined->member_id,
                       .generation = joined->generation + 1,
                       .entries = {{.topic = "invoices", .partition = 0, .offset = 1}}})
                  .code(),
              ErrorCode::fenced);
    ASSERT_TRUE(
        call(protocol::LeaveGroupRequest{.group = "billing", .member_id = joined->member_id}).ok());
    EXPECT_EQ(call(protocol::HeartbeatRequest{.group = "billing",
                                              .member_id = joined->member_id,
                                              .generation = joined->generation})
                  .code(),
              ErrorCode::unknown_member);
}

TEST_F(DispatcherTest, ServerStatusReportsVersionAndReadiness) {
    const auto status = call(protocol::ServerStatusRequest{});
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(status->server_version, kServerVersion);
    EXPECT_TRUE(status->ready);
    EXPECT_TRUE(status->not_ready_reasons.empty());
    EXPECT_EQ(status->incarnation, broker_->incarnation());
}

TEST_F(DispatcherTest, TheAuthorizerIsConsultedForTheNamedResource) {
    create("protected", 1);
    create("scratch", 1);
    EXPECT_EQ(call(protocol::DeleteTopicRequest{.name = "protected"}).code(),
              ErrorCode::permission_denied);
    EXPECT_TRUE(call(protocol::DeleteTopicRequest{.name = "scratch"}).ok());
}

TEST(DispatcherDecode, RejectsWhatIsNotARequestAndMalformedBodies) {
    for (const protocol::MessageType type :
         {protocol::MessageType::hello, protocol::MessageType::authenticate,
          protocol::MessageType::goodbye, static_cast<protocol::MessageType>(0x7777)}) {
        EXPECT_FALSE(Dispatcher::serves(type));
        EXPECT_EQ(Dispatcher::decode(type, {}).code(), ErrorCode::unsupported);
    }
    EXPECT_TRUE(Dispatcher::serves(protocol::MessageType::publish));
    EXPECT_EQ(Dispatcher::decode(protocol::MessageType::create_topic, as_bytes("\x05")).code(),
              ErrorCode::protocol_error);
}

}  // namespace
}  // namespace rivet::server
