// rivet::Client against a real server: every request type, pipelining over
// one connection, and the client's own bounds.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>

#include "client/support/client_fixture.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;
using ::testing::HasSubstr;

class ClientTest : public ClientFixture {};

TEST_F(ClientTest, ConnectsAndReportsServerStatus) {
    Client client = connect_client(options());
    const Result<ServerStatus> status = client.server_status();
    ASSERT_TRUE(status.ok()) << status.error().to_string();
    EXPECT_EQ(status->server_version, "rivetd 0.1.0");
    EXPECT_TRUE(status->ready);
    EXPECT_TRUE(status->not_ready_reasons.empty());
    const ClientStats stats = client.stats();
    EXPECT_TRUE(stats.connected);
    EXPECT_EQ(stats.connections, 1U);
    EXPECT_EQ(stats.pending_requests, 0U);
    EXPECT_EQ(stats.max_in_flight_requests, 32U);  // min(SDK default 32, server 32)
    EXPECT_FALSE(client.closed());
    EXPECT_EQ(sdk_version(), "0.1.0");
}

TEST_F(ClientTest, RejectsInvalidOptionsBeforeConnecting) {
    ClientOptions o = options();
    o.client_name = std::string(65, 'x');
    EXPECT_EQ(Client::connect(o).code(), ErrorCode::invalid_argument);
    o = options();
    o.max_response_bytes = 1024;
    EXPECT_EQ(Client::connect(o).code(), ErrorCode::invalid_argument);
    o = options();
    o.reconnect_backoff_max = milliseconds(1);
    EXPECT_EQ(Client::connect(o).code(), ErrorCode::invalid_argument);
    o = options();
    o.token = std::string(2000, 't');
    EXPECT_EQ(Client::connect(o).code(), ErrorCode::invalid_argument);
}

TEST_F(ClientTest, AdministersTopics) {
    Client client = connect_client(options());
    const Result<TopicInfo> created = client.create_topic(
        "orders", 3, TopicSettings{.durability = Durability::os_buffered, .retention_ms = 60'000});
    ASSERT_TRUE(created.ok()) << created.error().to_string();
    EXPECT_EQ(created->name, "orders");
    EXPECT_EQ(created->config.durability, Durability::os_buffered);
    EXPECT_EQ(created->config.retention_ms, 60'000);
    ASSERT_EQ(created->partitions.size(), 3U);
    for (std::uint32_t i = 0; i < 3; ++i) {
        EXPECT_EQ(created->partitions[i].index, i);
        EXPECT_EQ(created->partitions[i].high_watermark, 0U);
        EXPECT_EQ(created->partitions[i].state, PartitionState::healthy);
    }

    EXPECT_EQ(client.create_topic("orders", 3).code(), ErrorCode::already_exists);
    EXPECT_EQ(client.create_topic("bad name!", 1).code(), ErrorCode::invalid_argument);
    // Longer than the wire allows: refused locally, before anything is sent.
    EXPECT_EQ(client.create_topic(std::string(201, 'n'), 1).code(), ErrorCode::invalid_argument);

    const Result<TopicInfo> described = client.describe_topic("orders");
    ASSERT_TRUE(described.ok()) << described.error().to_string();
    EXPECT_EQ(described->topic_id, created->topic_id);

    ASSERT_TRUE(client.create_topic("audit", 1).ok());
    const Result<TopicPage> all = client.list_topics();
    ASSERT_TRUE(all.ok()) << all.error().to_string();
    ASSERT_EQ(all->topics.size(), 2U);
    EXPECT_EQ(all->topics[0].name, "audit");  // sorted by name
    EXPECT_EQ(all->topics[1].name, "orders");
    EXPECT_EQ(all->topics[1].partitions, 3U);
    EXPECT_FALSE(all->more);
    const Result<TopicPage> prefixed = client.list_topics("ord");
    ASSERT_TRUE(prefixed.ok());
    ASSERT_EQ(prefixed->topics.size(), 1U);
    const Result<TopicPage> after = client.list_topics("", "audit");
    ASSERT_TRUE(after.ok());
    ASSERT_EQ(after->topics.size(), 1U);
    EXPECT_EQ(after->topics[0].name, "orders");

    ASSERT_TRUE(client.delete_topic("orders").ok());
    EXPECT_EQ(client.describe_topic("orders").code(), ErrorCode::unknown_topic);
    EXPECT_EQ(client.delete_topic("orders").code(), ErrorCode::unknown_topic);
}

TEST_F(ClientTest, PublishesAndFetchesRecordsWithAllTheirFields) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("events", 1).ok());
    const std::vector<Record> first = {
        Record{.key = "k1",
               .value = "v1",
               .headers = {{"trace", "abc"}, {"bin", std::string("\0\1", 2)}},
               .timestamp_ms = 1'000},
        Record{.key = std::nullopt, .value = "v2", .headers = {}, .timestamp_ms = 2'000},
        Record{.key = "", .value = "", .headers = {}, .timestamp_ms = 3'000},
    };
    const Result<PublishResult> a = client.publish("events", 0, first);
    ASSERT_TRUE(a.ok()) << a.error().to_string();
    EXPECT_EQ(a->base_offset, 0U);
    EXPECT_EQ(a->record_count, 3U);
    EXPECT_EQ(a->ack_level, AckLevel::durable);  // fsync topic by default
    const Result<PublishResult> b = client.publish("events", 0, records_of({"v3", "v4"}));
    ASSERT_TRUE(b.ok()) << b.error().to_string();
    EXPECT_EQ(b->base_offset, 3U);

    const Result<FetchResult> all = client.fetch("events", 0, 0);
    ASSERT_TRUE(all.ok()) << all.error().to_string();
    ASSERT_EQ(all->messages.size(), 5U);
    EXPECT_EQ(all->next_offset, 5U);
    EXPECT_EQ(all->high_watermark, 5U);
    EXPECT_EQ(all->log_start_offset, 0U);
    const Message& m0 = all->messages[0];
    EXPECT_EQ(m0.topic, "events");
    EXPECT_EQ(m0.partition, 0U);
    EXPECT_EQ(m0.offset, 0U);
    EXPECT_EQ(m0.timestamp_ms, 1'000);
    EXPECT_EQ(m0.key, std::optional<std::string>("k1"));
    EXPECT_EQ(m0.value, "v1");
    EXPECT_EQ(m0.headers, first[0].headers);
    EXPECT_EQ(all->messages[1].key, std::nullopt);
    EXPECT_EQ(all->messages[2].key, std::optional<std::string>(""));
    for (std::uint64_t i = 0; i < 5; ++i) {
        EXPECT_EQ(all->messages[i].offset, i);
    }
    EXPECT_GT(all->messages[3].timestamp_ms, 3'000);  // stamped with the wall clock

    // A fetch from the middle of a batch skips the records before it.
    const Result<FetchResult> middle = client.fetch("events", 0, 1);
    ASSERT_TRUE(middle.ok());
    ASSERT_EQ(middle->messages.size(), 4U);
    EXPECT_EQ(middle->messages.front().offset, 1U);
    EXPECT_EQ(middle->messages.front().value, "v2");

    const Result<FetchResult> end = client.fetch("events", 0, 5);
    ASSERT_TRUE(end.ok());
    EXPECT_TRUE(end->messages.empty());
    EXPECT_EQ(end->next_offset, 5U);
    EXPECT_EQ(client.fetch("events", 0, 6).code(), ErrorCode::offset_out_of_range);
    EXPECT_EQ(client.fetch("events", 1, 0).code(), ErrorCode::unknown_partition);
    EXPECT_EQ(client.fetch("events", 0, 0, FetchOptions{.max_wait = seconds(31)}).code(),
              ErrorCode::invalid_argument);

    const Result<PartitionOffsets> earliest =
        client.list_offsets("events", 0, OffsetQuery::earliest());
    ASSERT_TRUE(earliest.ok());
    EXPECT_EQ(earliest->offset, std::optional<std::uint64_t>(0));
    const Result<PartitionOffsets> latest = client.list_offsets("events", 0, OffsetQuery::latest());
    ASSERT_TRUE(latest.ok());
    EXPECT_EQ(latest->offset, std::optional<std::uint64_t>(5));
    EXPECT_EQ(latest->high_watermark, 5U);
    // Timestamp lookups resolve to a record: the first batch above holds
    // records stamped 1000 to 3000, and 1500 is first reached by offset 1.
    const Result<PartitionOffsets> at =
        client.list_offsets("events", 0, OffsetQuery::at_timestamp(1'500));
    ASSERT_TRUE(at.ok());
    EXPECT_EQ(at->offset, std::optional<std::uint64_t>(1));
    ASSERT_TRUE(client.create_topic("stamped", 1).ok());
    for (const std::int64_t ts : {1'000, 2'000, 3'000}) {
        const std::vector<Record> one = {
            Record{.key = std::nullopt, .value = "t", .headers = {}, .timestamp_ms = ts}};
        ASSERT_TRUE(client.publish("stamped", 0, one).ok());
    }
    const Result<PartitionOffsets> exact =
        client.list_offsets("stamped", 0, OffsetQuery::at_timestamp(1'500));
    ASSERT_TRUE(exact.ok());
    EXPECT_EQ(exact->offset, std::optional<std::uint64_t>(1));
    const Result<PartitionOffsets> beyond =
        client.list_offsets("stamped", 0, OffsetQuery::at_timestamp(9'000));
    ASSERT_TRUE(beyond.ok());
    EXPECT_EQ(beyond->offset, std::nullopt);

    EXPECT_EQ(client.publish("events", 0, std::vector<Record>{}).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(client.publish("missing", 0, records_of({"x"})).code(), ErrorCode::unknown_topic);
}

TEST_F(ClientTest, FetchHonoursTheByteBudget) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("budget", 1).ok());
    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(client.publish("budget", 0, records_of({std::string(1000, 'x')})).ok());
    }
    // Each batch is about 1 KiB: a 2.5 KiB budget returns two whole batches.
    const Result<FetchResult> some = client.fetch("budget", 0, 0, FetchOptions{.max_bytes = 2'500});
    ASSERT_TRUE(some.ok()) << some.error().to_string();
    EXPECT_EQ(some->messages.size(), 2U);
    EXPECT_EQ(some->next_offset, 2U);
    // A budget smaller than one batch still returns that batch.
    const Result<FetchResult> one = client.fetch("budget", 0, 4, FetchOptions{.max_bytes = 1});
    ASSERT_TRUE(one.ok());
    ASSERT_EQ(one->messages.size(), 1U);
    EXPECT_EQ(one->messages[0].offset, 4U);
}

TEST_F(ClientTest, FailsRequestsLargerThanTheServerAcceptsLocally) {
    stop_server();
    server::ServerConfig config = sdk_server_config();
    config.max_payload_size = 64U << 10U;
    start_server_again(config);
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("small", 1).ok());
    const Result<PublishResult> big =
        client.publish("small", 0, records_of({std::string(100U << 10U, 'b')}));
    EXPECT_EQ(big.code(), ErrorCode::record_too_large) << big.error().to_string();
    // Nothing reached the server and the connection is intact.
    const Result<PublishResult> fits = client.publish("small", 0, records_of({"ok"}));
    ASSERT_TRUE(fits.ok()) << fits.error().to_string();
    EXPECT_EQ(fits->base_offset, 0U);
    EXPECT_EQ(client.stats().connections, 1U);
}

TEST_F(ClientTest, RunsConsumerGroupRequests) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("g", 2).ok());
    const std::vector<std::string> topics = {"g", "g"};  // duplicates are merged
    const Result<GroupMembership> a = client.join_group("grp", "", topics, seconds(10));
    ASSERT_TRUE(a.ok()) << a.error().to_string();
    EXPECT_FALSE(a->member_id.empty());
    EXPECT_NE(a->generation, 0U);
    EXPECT_EQ(a->session_timeout, seconds(10));
    ASSERT_EQ(a->assignment.size(), 2U);
    EXPECT_EQ(a->assignment[0], (TopicPartition{.topic = "g", .partition = 0}));
    ASSERT_TRUE(client.heartbeat("grp", a->member_id, a->generation).ok());

    ASSERT_TRUE(client.publish("g", 0, records_of({"a", "b", "c"})).ok());
    const std::vector<OffsetCommit> commit = {
        OffsetCommit{.topic = "g", .partition = 0, .offset = 3, .metadata = "meta"}};
    ASSERT_TRUE(client.commit_offsets("grp", a->member_id, a->generation, commit).ok());
    const std::vector<OffsetCommit> beyond = {
        OffsetCommit{.topic = "g", .partition = 0, .offset = 4, .metadata = ""}};
    EXPECT_EQ(client.commit_offsets("grp", a->member_id, a->generation, beyond).code(),
              ErrorCode::offset_out_of_range);
    const std::vector<OffsetCommit> twice = {commit[0], commit[0]};
    EXPECT_EQ(client.commit_offsets("grp", a->member_id, a->generation, twice).code(),
              ErrorCode::invalid_argument);
    // A generation this group never issued is fenced.
    EXPECT_EQ(client.commit_offsets("grp", a->member_id, a->generation + 1000, commit).code(),
              ErrorCode::fenced);

    const std::vector<TopicPartition> both = {{.topic = "g", .partition = 1},
                                              {.topic = "g", .partition = 0}};
    const Result<std::vector<CommittedOffset>> committed =
        client.fetch_committed_offsets("grp", both);
    ASSERT_TRUE(committed.ok()) << committed.error().to_string();
    ASSERT_EQ(committed->size(), 2U);
    EXPECT_EQ((*committed)[0].offset, std::optional<std::uint64_t>(3));
    EXPECT_EQ((*committed)[0].metadata, "meta");
    EXPECT_EQ((*committed)[1].offset, std::nullopt);

    // A second member starts a new generation: the first member's is stale.
    const Result<GroupMembership> b = client.join_group("grp", "", topics, seconds(10));
    ASSERT_TRUE(b.ok()) << b.error().to_string();
    EXPECT_GT(b->generation, a->generation);
    EXPECT_EQ(b->assignment.size(), 1U);
    EXPECT_EQ(client.heartbeat("grp", a->member_id, a->generation).code(),
              ErrorCode::rebalance_required);
    EXPECT_EQ(client.commit_offsets("grp", a->member_id, a->generation, commit).code(),
              ErrorCode::rebalance_required);
    // A partition the member does not own in the current generation is fenced.
    const Result<GroupMembership> a2 = client.join_group("grp", a->member_id, topics, seconds(10));
    ASSERT_TRUE(a2.ok());
    ASSERT_EQ(a2->generation, b->generation);
    const std::uint32_t owned_by_b = b->assignment[0].partition;
    const std::vector<OffsetCommit> not_mine = {
        OffsetCommit{.topic = "g", .partition = owned_by_b, .offset = 0, .metadata = ""}};
    EXPECT_EQ(client.commit_offsets("grp", a2->member_id, a2->generation, not_mine).code(),
              ErrorCode::fenced);

    ASSERT_TRUE(client.leave_group("grp", a->member_id).ok());
    ASSERT_TRUE(client.leave_group("grp", b->member_id).ok());
    EXPECT_EQ(client.leave_group("grp", b->member_id).code(), ErrorCode::unknown_member);
    // With no members left, manual positions are accepted.
    const std::vector<OffsetCommit> manual = {
        OffsetCommit{.topic = "g", .partition = 0, .offset = 1, .metadata = "reset"}};
    ASSERT_TRUE(client.commit_offsets("grp", "", 0, manual).ok());
    const Result<std::vector<CommittedOffset>> after = client.fetch_committed_offsets("grp", {});
    ASSERT_TRUE(after.ok());
    ASSERT_EQ(after->size(), 1U);
    EXPECT_EQ(after->front().offset, std::optional<std::uint64_t>(1));
}

TEST_F(ClientTest, PipelinesRequestsOverOneConnection) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("pipe", 1).ok());
    // A long poll parks at the high watermark...
    std::thread poller([&] {
        const Result<FetchResult> fetched =
            client.fetch("pipe", 0, 0, FetchOptions{.max_wait = seconds(10)});
        ASSERT_TRUE(fetched.ok()) << fetched.error().to_string();
        ASSERT_EQ(fetched->messages.size(), 1U);
        EXPECT_EQ(fetched->messages[0].value, "wake");
    });
    ASSERT_TRUE(eventually([&] { return client.stats().in_flight_requests == 1; }));
    // ...and a publish on the same connection does not wait behind it; it
    // wakes the poll instead.
    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(client.publish("pipe", 0, records_of({"wake"})).ok());
    EXPECT_LT(std::chrono::steady_clock::now() - start, seconds(5));
    poller.join();
    EXPECT_EQ(client.stats().connections, 1U);
}

TEST_F(ClientTest, BoundsRequestsInFlight) {
    ClientOptions o = options();
    o.max_in_flight_requests = 2;
    Client client = connect_client(o);
    ASSERT_TRUE(client.create_topic("bounded", 1).ok());
    EXPECT_EQ(client.stats().max_in_flight_requests, 2U);
    std::atomic<bool> done{false};
    std::atomic<std::size_t> peak{0};
    std::thread sampler([&] {
        while (!done.load()) {
            peak.store(std::max(peak.load(), client.stats().in_flight_requests));
            std::this_thread::yield();
        }
    });
    std::vector<std::thread> callers;
    std::atomic<int> failures{0};
    for (int t = 0; t < 8; ++t) {
        callers.emplace_back([&] {
            for (int i = 0; i < 25; ++i) {
                if (!client.describe_topic("bounded").ok()) {
                    ++failures;
                }
            }
        });
    }
    for (std::thread& t : callers) {
        t.join();
    }
    done.store(true);
    sampler.join();
    EXPECT_EQ(failures.load(), 0);
    EXPECT_LE(peak.load(), 2U);
    EXPECT_EQ(client.stats().pending_requests, 0U);
}

TEST_F(ClientTest, RefusesRequestsBeyondThePendingLimit) {
    ClientOptions o = options();
    o.max_pending_requests = 1;
    Client client = connect_client(o);
    ASSERT_TRUE(client.create_topic("full", 1).ok());
    std::thread poller([&] {
        EXPECT_EQ(client.fetch("full", 0, 0, FetchOptions{.max_wait = seconds(10)}).code(),
                  ErrorCode::cancelled);
    });
    ASSERT_TRUE(eventually([&] { return client.stats().pending_requests == 1; }));
    const Result<TopicInfo> refused = client.describe_topic("full");
    EXPECT_EQ(refused.code(), ErrorCode::resource_exhausted);
    EXPECT_THAT(refused.error().message(), HasSubstr("max_pending_requests"));
    client.close();
    poller.join();
}

}  // namespace
}  // namespace rivet::test
