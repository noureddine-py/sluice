// The idempotent producer (delivery.md section 7) against a real server: a
// batch whose answer is lost is re-sent and stored once, across a connection
// reset and across a server restart; at most a window of batches is in flight
// per partition; a producer the server has forgotten is reported as
// outcome_unknown and then obtains a new identity.

#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/producer.hpp>

#include "client/support/client_fixture.hpp"
#include "client/support/fault_proxy.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;
using ::testing::HasSubstr;

using Ack = std::future<Result<RecordMetadata>>;

// A Publish response frame: 24-byte header, envelope (code, empty message)
// and body (base offset, record count, ack level).
constexpr std::size_t kPublishResponseBytes = 24 + 2 + 2 + 8 + 4 + 1;

class IdempotentProducerTest : public ClientFixture {
  protected:
    [[nodiscard]] static Producer make_producer(const ClientOptions& client) {
        Result<Producer> producer = Producer::create(
            client, ProducerOptions{.linger = milliseconds(0), .idempotent = true});
        EXPECT_TRUE(producer.ok()) << producer.error().to_string();
        return std::move(producer).value();
    }

    [[nodiscard]] static Record value(std::string v) {
        return Record{
            .key = std::nullopt, .value = std::move(v), .headers = {}, .timestamp_ms = {}};
    }

    // Sends one record and waits for it, so the producer has learnt the
    // topic's metadata before the test starts losing answers.
    static void warm_up(Producer& producer, const std::string& topic) {
        const Result<RecordMetadata> stored = producer.send(topic, value("warm-up")).get();
        ASSERT_TRUE(stored.ok()) << stored.error().to_string();
    }

    [[nodiscard]] std::vector<std::string> stored_values(const std::string& topic) const {
        Client client = connect_client(options());
        std::vector<std::string> out;
        std::uint64_t offset = 0;
        for (;;) {
            const Result<FetchResult> fetched = client.fetch(topic, 0, offset);
            EXPECT_TRUE(fetched.ok()) << fetched.error().to_string();
            if (!fetched.ok() || fetched->messages.empty()) {
                return out;
            }
            for (const Message& m : fetched->messages) {
                out.push_back(m.value);
            }
            offset = fetched->next_offset;
        }
    }
};

TEST_F(IdempotentProducerTest, ResendsABatchWhoseAnswerWasLostAndStoresItOnce) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("once", 1).ok());
    FaultProxy proxy(port_);
    Producer producer = make_producer(options(proxy.port()));
    EXPECT_NE(producer.stats().producer_id, 0U);
    warm_up(producer, "once");
    const std::size_t dropped = proxy.bytes_dropped();
    proxy.drop_responses(true);
    Ack ack = producer.send("once", value("exactly-once"));
    // The server stored the batch and answered; the answer is lost.
    ASSERT_TRUE(eventually([&] { return high_watermark("once") == 2; }));
    ASSERT_TRUE(
        eventually([&] { return proxy.bytes_dropped() >= dropped + kPublishResponseBytes; }));
    proxy.sever();  // the producer reconnects and sends the batch again
    const Result<RecordMetadata> stored = ack.get();
    ASSERT_TRUE(stored.ok()) << stored.error().to_string();
    EXPECT_EQ(stored->offset, 1U);  // the original offsets, from the server's window
    std::this_thread::sleep_for(milliseconds(200));
    EXPECT_EQ(stored_values("once"), (std::vector<std::string>{"warm-up", "exactly-once"}));
}

TEST_F(IdempotentProducerTest, KeepsAWindowInFlightAndOrderAndOneCopyAcrossAReset) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("window", 1).ok());
    FaultProxy proxy(port_);
    Producer producer = make_producer(options(proxy.port()));
    warm_up(producer, "window");
    const std::size_t dropped = proxy.bytes_dropped();
    proxy.drop_responses(true);
    std::vector<Ack> acks;
    for (int i = 0; i < 30; ++i) {
        acks.push_back(producer.send("window", value("v" + std::to_string(i))));
    }
    // No answer comes back, so only the deduplication window is sent.
    ASSERT_TRUE(eventually([&] { return high_watermark("window") == 6; }));
    std::this_thread::sleep_for(milliseconds(300));
    EXPECT_EQ(high_watermark("window"), 6U);
    EXPECT_EQ(producer.stats().in_flight_batches, 5U);
    ASSERT_TRUE(
        eventually([&] { return proxy.bytes_dropped() >= dropped + 5 * kPublishResponseBytes; }));
    proxy.sever();
    for (std::uint64_t i = 0; i < acks.size(); ++i) {
        const Result<RecordMetadata> stored = acks[i].get();
        ASSERT_TRUE(stored.ok()) << i << ": " << stored.error().to_string();
        EXPECT_EQ(stored->offset, i + 1);
    }
    std::vector<std::string> expected{"warm-up"};
    for (int i = 0; i < 30; ++i) {
        expected.push_back("v" + std::to_string(i));
    }
    EXPECT_EQ(stored_values("window"), expected);
}

TEST_F(IdempotentProducerTest, StoresARetriedBatchOnceAcrossAServerRestart) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("restart", 1).ok());
    FaultProxy proxy(port_);
    Producer producer = make_producer(options(proxy.port()));
    warm_up(producer, "restart");
    const std::size_t dropped = proxy.bytes_dropped();
    proxy.drop_responses(true);
    Ack ack = producer.send("restart", value("survives"));
    ASSERT_TRUE(eventually([&] { return high_watermark("restart") == 2; }));
    ASSERT_TRUE(
        eventually([&] { return proxy.bytes_dropped() >= dropped + kPublishResponseBytes; }));
    proxy.drop_responses(false);
    // Recovery rebuilds the deduplication window from the active segment, so
    // the batch re-sent to the restarted server is recognised.
    restart_server();
    const Result<RecordMetadata> stored = ack.get();
    ASSERT_TRUE(stored.ok()) << stored.error().to_string();
    EXPECT_EQ(stored->offset, 1U);
    EXPECT_EQ(stored_values("restart"), (std::vector<std::string>{"warm-up", "survives"}));
}

TEST_F(IdempotentProducerTest, AForgottenProducerIsOutcomeUnknownThenGetsANewIdentity) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("forgotten", 1, TopicSettings{.segment_bytes = 1U << 20U}).ok());
    Producer producer = make_producer(options());
    ASSERT_TRUE(producer.send("forgotten", value(std::string(700'000, 'a'))).get().ok());
    // Another batch fills the segment, so the producer's only batch ends up
    // in a sealed segment, which recovery does not scan for producer state.
    ASSERT_TRUE(admin.publish("forgotten", 0, records_of({std::string(700'000, 'b')})).ok());
    const std::uint64_t first_identity = producer.stats().producer_id;
    restart_server();

    const Result<RecordMetadata> lost = producer.send("forgotten", value("unknown")).get();
    EXPECT_EQ(lost.code(), ErrorCode::outcome_unknown) << lost.error().to_string();
    EXPECT_THAT(lost.error().message(), HasSubstr("unknown_producer"));
    ASSERT_TRUE(eventually([&] { return producer.stats().producer_id != first_identity; }));
    const Result<RecordMetadata> renewed = producer.send("forgotten", value("renewed")).get();
    ASSERT_TRUE(renewed.ok()) << renewed.error().to_string();
    EXPECT_EQ(renewed->offset, 2U);  // the refused batch was not stored
    EXPECT_EQ(high_watermark("forgotten"), 3U);
}

TEST_F(IdempotentProducerTest, NeedsPermissionToPublishSomewhere) {
    constexpr std::string_view kAcl = R"(
[admin]
topic_create = "*"
cluster = "status, list_topics"

[writer]
topic_publish = "allowed"

[reader]
topic_consume = "allowed"
)";
    secure_server(kAcl, {"admin", "writer", "reader"});
    Client admin = connect_client(options_as("admin"));
    ASSERT_TRUE(admin.create_topic("allowed", 1).ok());
    EXPECT_EQ(Producer::create(options_as("reader"), ProducerOptions{.idempotent = true}).code(),
              ErrorCode::permission_denied);
    Producer writer = make_producer(options_as("writer"));
    const Result<RecordMetadata> stored = writer.send("allowed", value("permitted")).get();
    ASSERT_TRUE(stored.ok()) << stored.error().to_string();
    EXPECT_EQ(stored->offset, 0U);
}

}  // namespace
}  // namespace rivet::test
