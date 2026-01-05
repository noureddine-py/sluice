// rivet::Producer against a real server: acknowledgements, batching by
// linger and size, key-to-partition stability, per-partition order, the
// bounded buffer, delivery deadlines and close.

#include <chrono>
#include <future>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/producer.hpp>

#include "client/support/client_fixture.hpp"
#include "record/batch_format.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;
using ::testing::HasSubstr;

using Clock = std::chrono::steady_clock;
using Ack = std::future<Result<RecordMetadata>>;

class ProducerTest : public ClientFixture {
  protected:
    [[nodiscard]] Producer make_producer(const ProducerOptions& o) const {
        Result<Producer> producer = Producer::create(options(), o);
        EXPECT_TRUE(producer.ok()) << producer.error().to_string();
        return std::move(producer).value();
    }

    [[nodiscard]] static Record value(std::string v) {
        return Record{
            .key = std::nullopt, .value = std::move(v), .headers = {}, .timestamp_ms = {}};
    }
    [[nodiscard]] static Record keyed(std::string k, std::string v) {
        return Record{
            .key = std::move(k), .value = std::move(v), .headers = {}, .timestamp_ms = {}};
    }

    // Every message of one partition, in offset order.
    [[nodiscard]] std::vector<Message> read_all(Client& client, const std::string& topic,
                                                std::uint32_t partition) const {
        std::vector<Message> out;
        std::uint64_t offset = 0;
        for (;;) {
            const Result<FetchResult> fetched = client.fetch(topic, partition, offset);
            EXPECT_TRUE(fetched.ok()) << fetched.error().to_string();
            if (!fetched.ok() || fetched->messages.empty()) {
                return out;
            }
            for (const Message& m : fetched->messages) {
                out.push_back(m);
            }
            offset = fetched->next_offset;
        }
    }

    // The number of batches stored in a partition, from a raw fetch.
    [[nodiscard]] std::size_t batch_count(const std::string& topic) {
        std::unique_ptr<TestClient> raw = open_session();
        EXPECT_TRUE(raw);
        const Result<FetchedBatches> fetched = raw->fetch(protocol::FetchRequest{
            .topic = topic, .partition = 0, .offset = 0, .max_bytes = 1U << 20U, .max_wait_ms = 0});
        EXPECT_TRUE(fetched.ok()) << fetched.error().to_string();
        std::size_t count = 0;
        ByteSpan rest(fetched->batches);
        while (!rest.empty()) {
            const Result<record::BatchHeader> header = record::decode_batch_header(
                rest, record::BatchLimits::kMaxBatchBytesCap, ErrorCode::corrupt_data);
            EXPECT_TRUE(header.ok());
            rest = rest.subspan(header->batch_length);
            ++count;
        }
        return count;
    }
};

TEST_F(ProducerTest, AcknowledgesEveryRecordWithItsOffset) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("acks", 1).ok());
    Producer producer = make_producer(ProducerOptions{.linger = milliseconds(20)});
    std::vector<Ack> acks;
    for (int i = 0; i < 50; ++i) {
        acks.push_back(producer.send("acks", value("v" + std::to_string(i))));
    }
    for (std::uint64_t i = 0; i < acks.size(); ++i) {
        const Result<RecordMetadata> ack = acks[i].get();
        ASSERT_TRUE(ack.ok()) << ack.error().to_string();
        EXPECT_EQ(ack->topic, "acks");
        EXPECT_EQ(ack->partition, 0U);
        EXPECT_EQ(ack->offset, i);
        EXPECT_EQ(ack->ack_level, AckLevel::durable);
    }
    const std::vector<Message> stored = read_all(admin, "acks", 0);
    ASSERT_EQ(stored.size(), 50U);
    for (std::size_t i = 0; i < stored.size(); ++i) {
        EXPECT_EQ(stored[i].value, "v" + std::to_string(i));
    }
    const ProducerStats stats = producer.stats();
    EXPECT_EQ(stats.buffered_bytes, 0U);
    EXPECT_EQ(stats.buffered_records, 0U);
    EXPECT_EQ(stats.in_flight_batches, 0U);
}

TEST_F(ProducerTest, LingerGathersRecordsIntoOneBatch) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("linger", 1).ok());
    Producer producer = make_producer(ProducerOptions{.linger = milliseconds(300)});
    std::vector<Ack> acks;
    for (int i = 0; i < 10; ++i) {
        acks.push_back(producer.send("linger", value("x")));
    }
    for (Ack& ack : acks) {
        ASSERT_TRUE(ack.get().ok());
    }
    EXPECT_EQ(batch_count("linger"), 1U);
}

TEST_F(ProducerTest, ZeroLingerSendsEachRecordAtOnce) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("eager", 1).ok());
    Producer producer = make_producer(ProducerOptions{.linger = milliseconds(0)});
    for (int i = 0; i < 5; ++i) {
        ASSERT_TRUE(producer.send("eager", value("x")).get().ok());
    }
    EXPECT_EQ(batch_count("eager"), 5U);
}

TEST_F(ProducerTest, BatchBytesSealsFullBatches) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("sized", 1).ok());
    Producer producer =
        make_producer(ProducerOptions{.batch_bytes = 300, .linger = milliseconds(10'000)});
    std::vector<Ack> acks;
    for (int i = 0; i < 9; ++i) {
        acks.push_back(producer.send("sized", value(std::string(100, 'x'))));
    }
    ASSERT_TRUE(producer.flush(seconds(10)).ok());
    for (Ack& ack : acks) {
        ASSERT_TRUE(ack.get().ok());
    }
    // Records encode to 119 bytes: a 64-byte header and two records reach
    // 302, so four batches of two are sealed by size and flush() sends the
    // ninth record alone.
    EXPECT_EQ(batch_count("sized"), 5U);
}

TEST_F(ProducerTest, KeysMapToStablePartitionsAndKeepTheirOrder) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("keyed", 4).ok());
    Producer producer = make_producer(ProducerOptions{.linger = milliseconds(2)});
    constexpr int kKeys = 16;
    constexpr int kRounds = 40;
    std::vector<std::pair<std::string, Ack>> acks;
    for (int round = 0; round < kRounds; ++round) {
        for (int k = 0; k < kKeys; ++k) {
            const std::string key = "user-" + std::to_string(k);
            acks.emplace_back(key, producer.send("keyed", keyed(key, std::to_string(round))));
        }
    }
    std::set<std::uint32_t> used;
    for (auto& [key, ack] : acks) {
        const Result<RecordMetadata> stored = ack.get();
        ASSERT_TRUE(stored.ok()) << stored.error().to_string();
        EXPECT_EQ(stored->partition, partition_for_key(key, 4)) << key;
        used.insert(stored->partition);
    }
    EXPECT_GT(used.size(), 1U);
    // Within each partition, each key's records appear in the order sent.
    std::size_t total = 0;
    for (std::uint32_t p = 0; p < 4; ++p) {
        std::map<std::string, int> last;
        for (const Message& m : read_all(admin, "keyed", p)) {
            ASSERT_TRUE(m.key);
            EXPECT_EQ(partition_for_key(*m.key, 4), p);
            const int round = std::stoi(m.value);
            const auto it = last.find(*m.key);
            if (it != last.end()) {
                EXPECT_EQ(round, it->second + 1) << *m.key;
            } else {
                EXPECT_EQ(round, 0) << *m.key;
            }
            last[*m.key] = round;
            ++total;
        }
    }
    EXPECT_EQ(total, static_cast<std::size_t>(kKeys * kRounds));
}

TEST_F(ProducerTest, UnkeyedRecordsMoveAcrossPartitionsBatchByBatch) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("spread", 3).ok());
    Producer producer =
        make_producer(ProducerOptions{.batch_bytes = 500, .linger = milliseconds(1'000)});
    std::vector<Ack> acks;
    for (int i = 0; i < 60; ++i) {
        acks.push_back(producer.send("spread", value(std::string(100, 'u'))));
    }
    ASSERT_TRUE(producer.flush(seconds(10)).ok());
    std::set<std::uint32_t> used;
    for (Ack& ack : acks) {
        const Result<RecordMetadata> stored = ack.get();
        ASSERT_TRUE(stored.ok()) << stored.error().to_string();
        used.insert(stored->partition);
    }
    EXPECT_EQ(used.size(), 3U);
}

TEST_F(ProducerTest, ConcurrentSendersKeepPerKeyOrder) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("threads", 2).ok());
    Producer producer = make_producer(ProducerOptions{.linger = milliseconds(1)});
    constexpr std::size_t kThreads = 4;
    constexpr int kPerThread = 200;
    std::vector<std::thread> senders;
    std::vector<std::vector<Ack>> acks(kThreads);
    for (std::size_t t = 0; t < kThreads; ++t) {
        senders.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                acks[t].push_back(
                    producer.send("threads", keyed("t" + std::to_string(t), std::to_string(i))));
            }
        });
    }
    for (std::thread& s : senders) {
        s.join();
    }
    for (std::vector<Ack>& list : acks) {
        std::uint64_t previous = 0;
        bool first = true;
        for (Ack& ack : list) {
            const Result<RecordMetadata> stored = ack.get();
            ASSERT_TRUE(stored.ok()) << stored.error().to_string();
            if (!first) {
                EXPECT_GT(stored->offset, previous);  // one key, one partition, in order
            }
            previous = stored->offset;
            first = false;
        }
    }
}

TEST_F(ProducerTest, FullBufferBlocksForMaxBlockThenRefusesTheRecord) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("full", 1).ok());
    Producer producer = make_producer(ProducerOptions{
        .max_buffered_bytes = 4'096, .linger = milliseconds(0), .max_block = milliseconds(200)});
    ASSERT_TRUE(producer.send("full", value("warm-up")).get().ok());  // learns the topic
    stop_server();  // nothing can be acknowledged now
    const std::string payload(1'000, 'b');
    std::vector<Ack> accepted;
    for (int i = 0; i < 4; ++i) {
        accepted.push_back(producer.send("full", value(payload)));
    }
    EXPECT_LE(producer.stats().buffered_bytes, 4'096U);
    EXPECT_EQ(producer.stats().buffered_records, 4U);
    const auto start = Clock::now();
    Ack refused = producer.send("full", value(payload));
    const auto elapsed = Clock::now() - start;
    ASSERT_EQ(refused.wait_for(seconds(0)), std::future_status::ready);
    const Result<RecordMetadata> result = refused.get();
    EXPECT_EQ(result.code(), ErrorCode::resource_exhausted) << result.error().to_string();
    EXPECT_THAT(result.error().message(), HasSubstr("buffer"));
    EXPECT_GE(elapsed, milliseconds(180));
    EXPECT_LT(elapsed, seconds(3));
    EXPECT_EQ(producer.stats().buffered_records, 4U);  // the refused record was not accepted
    // The accepted records are still pending, waiting for the server.
    for (Ack& ack : accepted) {
        EXPECT_EQ(ack.wait_for(seconds(0)), std::future_status::timeout);
    }
    start_server_again();
    for (Ack& ack : accepted) {
        const Result<RecordMetadata> stored = ack.get();
        EXPECT_TRUE(stored.ok()) << stored.error().to_string();
    }
}

TEST_F(ProducerTest, BlockedSendResumesWhenAcknowledgementsFreeSpace) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("resume", 1).ok());
    Producer producer = make_producer(ProducerOptions{
        .max_buffered_bytes = 4'096, .linger = milliseconds(0), .max_block = seconds(20)});
    ASSERT_TRUE(producer.send("resume", value("warm-up")).get().ok());
    stop_server();
    const std::string payload(1'000, 'c');
    std::vector<Ack> accepted;
    for (int i = 0; i < 4; ++i) {
        accepted.push_back(producer.send("resume", value(payload)));
    }
    std::future<Ack> blocked =
        std::async(std::launch::async, [&] { return producer.send("resume", value("last")); });
    EXPECT_EQ(blocked.wait_for(milliseconds(300)), std::future_status::timeout);  // still blocked
    start_server_again();
    for (std::uint64_t i = 0; i < accepted.size(); ++i) {
        const Result<RecordMetadata> stored = accepted[i].get();
        ASSERT_TRUE(stored.ok()) << stored.error().to_string();
        EXPECT_EQ(stored->offset, i + 1);
    }
    const Result<RecordMetadata> last = blocked.get().get();
    ASSERT_TRUE(last.ok()) << last.error().to_string();
    EXPECT_EQ(last->offset, 5U);
}

TEST_F(ProducerTest, DeliveryTimeoutFailsUnsentRecordsWithNotSent) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("expire", 1).ok());
    Producer producer = make_producer(
        ProducerOptions{.linger = milliseconds(0), .delivery_timeout = milliseconds(300)});
    ASSERT_TRUE(producer.send("expire", value("warm-up")).get().ok());
    stop_server();
    const auto start = Clock::now();
    const Result<RecordMetadata> result = producer.send("expire", value("late")).get();
    EXPECT_EQ(result.code(), ErrorCode::not_sent) << result.error().to_string();
    EXPECT_LT(Clock::now() - start, seconds(3));
    // Futures are completed just before the buffer space is released.
    EXPECT_TRUE(eventually([&] { return producer.stats().buffered_records == 0; }));
}

TEST_F(ProducerTest, FlushSendsEverythingAndTimesOutWhenItCannot) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("flush", 1).ok());
    Producer producer = make_producer(ProducerOptions{.linger = seconds(30)});
    std::vector<Ack> acks;
    for (int i = 0; i < 3; ++i) {
        acks.push_back(producer.send("flush", value("f")));
    }
    ASSERT_TRUE(producer.flush(seconds(10)).ok());
    for (Ack& ack : acks) {
        ASSERT_EQ(ack.wait_for(seconds(0)), std::future_status::ready);
        EXPECT_TRUE(ack.get().ok());
    }
    stop_server();
    Ack stuck = producer.send("flush", value("stuck"));
    EXPECT_EQ(producer.flush(milliseconds(200)).code(), ErrorCode::timed_out);
    producer.close();
    EXPECT_EQ(stuck.get().code(), ErrorCode::not_sent);
}

TEST_F(ProducerTest, CloseFailsRecordsThatWereNeverSent) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("closing", 1).ok());
    Producer producer = make_producer(ProducerOptions{.linger = seconds(30)});
    std::vector<Ack> acks;
    for (int i = 0; i < 3; ++i) {
        acks.push_back(producer.send("closing", value("never")));
    }
    producer.close();
    for (Ack& ack : acks) {
        const Result<RecordMetadata> result = ack.get();
        EXPECT_EQ(result.code(), ErrorCode::not_sent);
        EXPECT_THAT(result.error().message(), HasSubstr("closed"));
    }
    EXPECT_EQ(producer.send("closing", value("after")).get().code(), ErrorCode::not_sent);
    EXPECT_EQ(high_watermark("closing"), 0U);
}

TEST_F(ProducerTest, CloseWithATimeoutDeliversWhatIsBuffered) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("drain", 1).ok());
    Producer producer = make_producer(ProducerOptions{.linger = seconds(30)});
    Ack ack = producer.send("drain", value("delivered"));
    producer.close(seconds(10));
    EXPECT_TRUE(ack.get().ok());
    EXPECT_EQ(high_watermark("drain"), 1U);
}

TEST_F(ProducerTest, RefusesWhatTheServerWouldReject) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("limits", 2, TopicSettings{.max_batch_bytes = 1'024}).ok());
    Producer producer = make_producer(ProducerOptions{});
    EXPECT_EQ(producer.send("missing", value("x")).get().code(), ErrorCode::unknown_topic);
    EXPECT_EQ(producer.send("limits", 2, value("x")).get().code(), ErrorCode::unknown_partition);
    EXPECT_EQ(producer.send("limits", value(std::string(2'000, 'l'))).get().code(),
              ErrorCode::record_too_large);
    const Result<RecordMetadata> fits = producer.send("limits", 1, value("fits")).get();
    ASSERT_TRUE(fits.ok()) << fits.error().to_string();
    EXPECT_EQ(fits->partition, 1U);
}

}  // namespace
}  // namespace rivet::test
