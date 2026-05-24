// Behaviour of a real server over TCP: the handshake, the request paths, and
// how protocol errors end (or do not end) a connection.

#include <chrono>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "integration/support/server_fixture.hpp"
#include "observability/metrics.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/envelope.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/producer_messages.hpp"
#include "protocol/status_messages.hpp"
#include "record/batch_builder.hpp"
#include "support/batches.hpp"

namespace rivet::test {
namespace {

using namespace std::chrono_literals;
using protocol::MessageType;

class ServerTest : public ServerFixture {
  protected:
    void SetUp() override { start_server(); }
};

// The frames a server sent before closing, and the code of the last one.
void expect_closed_with(TestClient& client, MessageType type, ErrorCode code) {
    const Result<std::vector<protocol::Frame>> frames = client.read_until_closed();
    ASSERT_TRUE(frames.ok()) << frames.error().to_string();
    ASSERT_FALSE(frames->empty()) << "closed without saying why";
    const protocol::Frame& last = frames->back();
    EXPECT_EQ(last.header.type, type);
    EXPECT_TRUE(last.header.flags.response);
    EXPECT_EQ(status_of(last).code(), code);
    if (type == MessageType::goodbye) {
        EXPECT_EQ(last.header.correlation_id, 0U);
    }
}

TEST_F(ServerTest, HelloNegotiatesTheVersionAndAdvertisesTheServerLimits) {
    std::unique_ptr<TestClient> client = connect();
    ASSERT_TRUE(client);
    const auto hello = client->hello(1U << 20U, {.min = 1, .max = 9});
    ASSERT_TRUE(hello.ok()) << hello.error().to_string();
    EXPECT_EQ(hello->version, 1);
    EXPECT_EQ(hello->max_payload_size, test_config().max_payload_size);
    EXPECT_EQ(hello->max_in_flight_requests, test_config().max_in_flight_requests);
    EXPECT_TRUE(client->call(protocol::ServerStatusRequest{}).ok());
}

TEST_F(ServerTest, AVersionMismatchIsAnsweredThenTheConnectionCloses) {
    std::unique_ptr<TestClient> client = connect();
    ASSERT_TRUE(client);
    EXPECT_EQ(client->hello(1U << 20U, {.min = 2, .max = 3}).code(),
              ErrorCode::unsupported_version);
    const auto rest = client->read_until_closed();
    ASSERT_TRUE(rest.ok()) << rest.error().to_string();
    EXPECT_TRUE(rest->empty());
}

TEST_F(ServerTest, TheFirstFrameMustBeHello) {
    std::unique_ptr<TestClient> client = connect();
    ASSERT_TRUE(client);
    ASSERT_TRUE(client->send(protocol::ServerStatusRequest{}, 1).ok());
    expect_closed_with(*client, MessageType::goodbye, ErrorCode::protocol_error);
}

TEST_F(ServerTest, ASecondHelloIsAProtocolError) {
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    ASSERT_TRUE(client->send(protocol::HelloRequest{.max_payload_size = 1U << 20U}, 9).ok());
    expect_closed_with(*client, MessageType::goodbye, ErrorCode::protocol_error);
}

TEST_F(ServerTest, PublishAndFetchCarryBinaryPayloadsIntact) {
    create_topic("binary");
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    std::vector<std::string> values;
    for (int i = 0; i < 4; ++i) {
        std::string value;
        for (int b = 0; b < 256; ++b) {
            value.push_back(static_cast<char>((b + i) & 0xFF));
        }
        values.push_back(std::move(value));
    }
    const Bytes batch = make_batch(0, values);
    const auto ack =
        client->call(protocol::PublishRequest{.topic = "binary", .partition = 0, .batch = batch});
    ASSERT_TRUE(ack.ok()) << ack.error().to_string();
    EXPECT_EQ(ack->record_count, 4U);
    EXPECT_EQ(ack->ack_level, protocol::AckLevel::durable);

    const auto fetched =
        client->fetch({.topic = "binary", .partition = 0, .offset = 0, .max_bytes = 1U << 20U});
    ASSERT_TRUE(fetched.ok()) << fetched.error().to_string();
    EXPECT_EQ(fetched->high_watermark, 4U);
    EXPECT_EQ(values_in(fetched->batches), values);
}

TEST_F(ServerTest, PipelinedPublishesToOnePartitionGetAscendingOffsetsInSendOrder) {
    create_topic("ordered");
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    // More publishes than the in-flight limit, of uneven size so that their
    // validation takes uneven time, all sent before any response is read.
    constexpr std::uint64_t kPublishes = 100;
    std::vector<std::string> expected;
    for (std::uint64_t i = 0; i < kPublishes; ++i) {
        expected.push_back(std::to_string(i) + std::string((i * 7919) % 50'000, 'p'));
        const Bytes batch = make_batch(0, {expected.back()});
        ASSERT_TRUE(
            client
                ->send(protocol::PublishRequest{.topic = "ordered", .partition = 0, .batch = batch},
                       i + 1)
                .ok());
    }
    std::map<std::uint64_t, std::uint64_t> base_offset_of;  // correlation id -> base offset
    for (std::uint64_t i = 0; i < kPublishes; ++i) {
        const auto frame = client->read_frame();
        ASSERT_TRUE(frame.ok()) << frame.error().to_string();
        const auto envelope = protocol::decode_response_envelope(frame->payload);
        ASSERT_TRUE(envelope.ok() && envelope->status.ok());
        const auto ack = protocol::PublishResponse::decode(envelope->body);
        ASSERT_TRUE(ack.ok());
        base_offset_of[frame->header.correlation_id] = ack->base_offset;
    }
    ASSERT_EQ(base_offset_of.size(), kPublishes);
    for (const auto& [id, offset] : base_offset_of) {
        EXPECT_EQ(offset, id - 1) << "publish " << id;
    }
    const auto fetched =
        client->fetch({.topic = "ordered", .partition = 0, .offset = 0, .max_bytes = 8U << 20U});
    ASSERT_TRUE(fetched.ok());
    EXPECT_EQ(values_in(fetched->batches), expected);
}

TEST_F(ServerTest, ADeduplicatingProducerIsAppendedOnceWhateverItRetries) {
    create_topic("payments");
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    const auto producer = client->call(protocol::InitProducerRequest{});
    ASSERT_TRUE(producer.ok()) << producer.error().to_string();
    EXPECT_NE(producer->producer_id, 0U);
    EXPECT_NE(client->call(protocol::InitProducerRequest{})->producer_id, producer->producer_id);

    const auto batch_with_sequence = [&](std::uint32_t sequence, const std::string& value) {
        record::BatchBuilder builder(record::BatchLimits{});
        EXPECT_TRUE(builder.add({.value = as_bytes(value)}).ok());
        return builder.finish(0, record::ProducerInfo{.producer_id = producer->producer_id,
                                                      .producer_epoch = producer->producer_epoch,
                                                      .base_sequence = sequence});
    };
    const Bytes first = batch_with_sequence(0, "charge-1");
    const auto original =
        client->call(protocol::PublishRequest{.topic = "payments", .partition = 0, .batch = first});
    ASSERT_TRUE(original.ok()) << original.error().to_string();
    // A retry of the same batch, as after an outcome_unknown, is acknowledged
    // with the original offsets and not appended again.
    const auto retry =
        client->call(protocol::PublishRequest{.topic = "payments", .partition = 0, .batch = first});
    ASSERT_TRUE(retry.ok()) << retry.error().to_string();
    EXPECT_EQ(retry->base_offset, original->base_offset);

    const Bytes second = batch_with_sequence(1, "charge-2");
    const auto next = client->call(
        protocol::PublishRequest{.topic = "payments", .partition = 0, .batch = second});
    ASSERT_TRUE(next.ok());
    EXPECT_EQ(next->base_offset, original->base_offset + 1);

    const auto fetched =
        client->fetch({.topic = "payments", .partition = 0, .offset = 0, .max_bytes = 1U << 20U});
    ASSERT_TRUE(fetched.ok());
    EXPECT_EQ(values_in(fetched->batches), (std::vector<std::string>{"charge-1", "charge-2"}));
}

TEST_F(ServerTest, ResponsesArriveInCompletionOrderAndALongPollWakesOnPublish) {
    create_topic("events");
    std::unique_ptr<TestClient> consumer = open_session();
    std::unique_ptr<TestClient> producer = open_session();
    ASSERT_TRUE(consumer && producer);

    // Request 1 waits at the high watermark; request 2 completes first.
    ASSERT_TRUE(consumer
                    ->send(protocol::FetchRequest{.topic = "events",
                                                  .partition = 0,
                                                  .offset = 0,
                                                  .max_bytes = 1U << 20U,
                                                  .max_wait_ms = 20'000},
                           1)
                    .ok());
    ASSERT_TRUE(consumer->send(protocol::ServerStatusRequest{}, 2).ok());
    const auto first = consumer->read_frame();
    ASSERT_TRUE(first.ok());
    EXPECT_EQ(first->header.correlation_id, 2U);

    const auto started = std::chrono::steady_clock::now();
    ASSERT_TRUE(producer
                    ->call(protocol::PublishRequest{
                        .topic = "events", .partition = 0, .batch = make_batch(0, {"wake"})})
                    .ok());
    const auto second = consumer->read_frame();
    ASSERT_TRUE(second.ok());
    EXPECT_EQ(second->header.correlation_id, 1U);
    EXPECT_LT(std::chrono::steady_clock::now() - started, 10s)
        << "woken by the publish, not the deadline";
    const auto fetched = fetched_batches_of(*second);
    ASSERT_TRUE(fetched.ok()) << fetched.error().to_string();
    EXPECT_EQ(values_in(fetched->batches), std::vector<std::string>{"wake"});
}

TEST_F(ServerTest, AnOversizedFrameIsRefusedFromItsHeaderAlone) {
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    Bytes header;
    ByteWriter w(header);
    ASSERT_TRUE(protocol::encode_frame_header({.type = MessageType::publish,
                                               .payload_size = protocol::kMaxPayloadSize,
                                               .correlation_id = 1},
                                              w)
                    .ok());
    ASSERT_TRUE(client->send_bytes(header).ok());
    expect_closed_with(*client, MessageType::goodbye, ErrorCode::resource_exhausted);
    // Rejected before any payload storage was allocated.
    EXPECT_LT(server_->stats().peak_session_inbound_bytes, 64U << 10U);
}

TEST_F(ServerTest, AMalformedBodyIsAnsweredThenTheConnectionCloses) {
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    ASSERT_TRUE(client->send_frame(MessageType::create_topic, 5, as_bytes("\x03\x00ab")).ok());
    expect_closed_with(*client, MessageType::create_topic, ErrorCode::protocol_error);
}

TEST_F(ServerTest, AnUnknownMessageTypeIsUnsupportedAndTheConnectionSurvives) {
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    ASSERT_TRUE(client->send_frame(static_cast<MessageType>(0x7777), 3, as_bytes("??")).ok());
    const auto answer = client->expect_response(static_cast<MessageType>(0x7777), 3, kWireTimeout);
    ASSERT_TRUE(answer.ok()) << answer.error().to_string();
    EXPECT_EQ(status_of(*answer).code(), ErrorCode::unsupported);
    EXPECT_TRUE(client->call(protocol::ServerStatusRequest{}).ok());
}

TEST_F(ServerTest, FramesThatBreakTheRequestRulesCloseTheConnection) {
    {
        std::unique_ptr<TestClient> client = open_session();
        ASSERT_TRUE(client);
        ASSERT_TRUE(client->send_frame(MessageType::server_status, 4, {}, {.response = true}).ok());
        expect_closed_with(*client, MessageType::goodbye, ErrorCode::protocol_error);
    }
    {
        std::unique_ptr<TestClient> client = open_session();
        ASSERT_TRUE(client);
        ASSERT_TRUE(client->send(protocol::ServerStatusRequest{}, 0).ok());
        expect_closed_with(*client, MessageType::goodbye, ErrorCode::protocol_error);
    }
    {
        create_topic("slow");
        std::unique_ptr<TestClient> client = open_session();
        ASSERT_TRUE(client);
        const protocol::FetchRequest wait{
            .topic = "slow", .partition = 0, .offset = 0, .max_bytes = 1, .max_wait_ms = 20'000};
        ASSERT_TRUE(client->send(wait, 7).ok());
        ASSERT_TRUE(client->send(wait, 7).ok());  // 7 is still in flight
        expect_closed_with(*client, MessageType::goodbye, ErrorCode::protocol_error);
    }
}

TEST_F(ServerTest, RequestErrorsKeepTheConnection) {
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    EXPECT_EQ(client->fetch({.topic = "missing", .partition = 0, .max_bytes = 1}).code(),
              ErrorCode::unknown_topic);
    EXPECT_EQ(
        client->call(protocol::CreateTopicRequest{.name = "bad name", .partitions = 1}).code(),
        ErrorCode::invalid_argument);
    // Authentication is disabled on this server.
    EXPECT_EQ(client
                  ->call(protocol::AuthenticateRequest{.mechanism = "token",
                                                       .credential = to_bytes("secret")})
                  .code(),
              ErrorCode::unsupported);
    EXPECT_TRUE(client->call(protocol::ServerStatusRequest{}).ok());
}

TEST_F(ServerTest, TopicAdministrationOverTheWire) {
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    const auto created = client->call(
        protocol::CreateTopicRequest{.name = "orders",
                                     .partitions = 3,
                                     .config = {.durability = protocol::Durability::os_buffered}});
    ASSERT_TRUE(created.ok()) << created.error().to_string();
    EXPECT_EQ(created->partitions.size(), 3U);
    EXPECT_EQ(created->config.durability, protocol::Durability::os_buffered);
    EXPECT_EQ(client->call(protocol::CreateTopicRequest{.name = "orders", .partitions = 1}).code(),
              ErrorCode::already_exists);

    const auto described = client->call(protocol::DescribeTopicRequest{.name = "orders"});
    ASSERT_TRUE(described.ok());
    EXPECT_EQ(*described, *created);

    const auto listed = client->call(protocol::ListTopicsRequest{.prefix = "ord"});
    ASSERT_TRUE(listed.ok());
    ASSERT_EQ(listed->topics.size(), 1U);
    EXPECT_EQ(listed->topics[0].partitions, 3U);

    ASSERT_TRUE(client->call(protocol::DeleteTopicRequest{.name = "orders"}).ok());
    EXPECT_EQ(client->call(protocol::DescribeTopicRequest{.name = "orders"}).code(),
              ErrorCode::unknown_topic);
}

TEST_F(ServerTest, PartitionsAreAddedOverTheWire) {
    create_topic("orders", 1);
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    const auto grown =
        client->call(protocol::CreatePartitionsRequest{.name = "orders", .partitions = 3});
    ASSERT_TRUE(grown.ok()) << grown.error().to_string();
    ASSERT_EQ(grown->partitions.size(), 3U);
    EXPECT_EQ(grown->partitions[2].index, 2U);
    EXPECT_TRUE(client
                    ->call(protocol::PublishRequest{
                        .topic = "orders", .partition = 2, .batch = make_batch(0, {"x"})})
                    .ok())
        << "a new partition takes records as soon as the response arrives";
    EXPECT_EQ(
        client->call(protocol::CreatePartitionsRequest{.name = "orders", .partitions = 3}).code(),
        ErrorCode::invalid_argument);
    EXPECT_EQ(
        client->call(protocol::CreatePartitionsRequest{.name = "missing", .partitions = 3}).code(),
        ErrorCode::unknown_topic);
    const auto listed = client->call(protocol::ListTopicsRequest{.prefix = "ord"});
    ASSERT_TRUE(listed.ok());
    EXPECT_EQ(listed->topics[0].partitions, 3U);
}

TEST_F(ServerTest, RequestDurationsAreRecordedPerRequestType) {
    create_topic("timed", 1);
    std::unique_ptr<TestClient> client = open_session();
    ASSERT_TRUE(client);
    ASSERT_TRUE(client->call(protocol::DescribeTopicRequest{.name = "timed"}).ok());
    EXPECT_EQ(client->call(protocol::DescribeTopicRequest{.name = "missing"}).code(),
              ErrorCode::unknown_topic);
    obs::MetricsRegistry registry;
    registry.add_collector([this](obs::MetricsWriter& w) { server_->collect_metrics(w); });
    const std::string text = registry.render_prometheus();
    EXPECT_NE(text.find("# TYPE rivet_request_seconds histogram\n"), std::string::npos) << text;
    EXPECT_NE(text.find("rivet_request_seconds_count{request=\"create_topic\"} 1\n"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("rivet_request_seconds_count{request=\"describe_topic\"} 2\n"),
              std::string::npos)
        << "failed requests are timed too";
    EXPECT_NE(text.find("rivet_request_seconds_count{request=\"publish\"} 0\n"), std::string::npos)
        << "every served type has a series, so rates are defined from the start";
    EXPECT_EQ(text.find("request=\"hello\""), std::string::npos)
        << "Hello is the session's, not a dispatched request";
}

TEST_F(ServerTest, ConsumerGroupsOverTheWire) {
    create_topic("invoices", 2);
    std::unique_ptr<TestClient> first = open_session();
    std::unique_ptr<TestClient> second = open_session();
    ASSERT_TRUE(first && second);
    ASSERT_TRUE(first
                    ->call(protocol::PublishRequest{
                        .topic = "invoices", .partition = 0, .batch = make_batch(0, {"a", "b"})})
                    .ok());

    const protocol::JoinGroupRequest join{
        .group = "billing", .member_id = {}, .session_timeout_ms = 30'000, .topics = {"invoices"}};
    const auto a = first->call(join);
    ASSERT_TRUE(a.ok()) << a.error().to_string();
    ASSERT_EQ(a->assignment.size(), 1U);
    EXPECT_EQ(a->assignment[0].partitions.size(), 2U);
    const auto commit = [&](TestClient& client, const protocol::JoinGroupResponse& member,
                            std::uint64_t generation, std::uint32_t partition) {
        return client.call(protocol::CommitOffsetsRequest{
            .group = "billing",
            .member_id = member.member_id,
            .generation = generation,
            .entries = {{.topic = "invoices", .partition = partition, .offset = 2}}});
    };
    ASSERT_TRUE(commit(*first, *a, a->generation, 0).ok());

    // A second member joins: a new generation, and the first member's old one
    // is no longer accepted.
    const auto b = second->call(join);
    ASSERT_TRUE(b.ok());
    EXPECT_GT(b->generation, a->generation);
    EXPECT_EQ(commit(*first, *a, a->generation, 0).code(), ErrorCode::rebalance_required);
    EXPECT_EQ(commit(*first, *a, b->generation + 100, 0).code(), ErrorCode::fenced);

    const auto positions = second->call(protocol::FetchCommittedOffsetsRequest{
        .group = "billing", .partitions = {{.topic = "invoices", .partition = 0}}});
    ASSERT_TRUE(positions.ok());
    ASSERT_EQ(positions->entries.size(), 1U);
    EXPECT_EQ(positions->entries[0].offset, 2U);

    EXPECT_TRUE(second
                    ->call(protocol::HeartbeatRequest{
                        .group = "billing", .member_id = b->member_id, .generation = b->generation})
                    .ok());
    EXPECT_TRUE(
        second->call(protocol::LeaveGroupRequest{.group = "billing", .member_id = b->member_id})
            .ok());
}

}  // namespace
}  // namespace rivet::test
