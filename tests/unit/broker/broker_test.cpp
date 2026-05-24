#include "broker/broker.hpp"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <thread>

#include <asio/bind_cancellation_slot.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/co_spawn.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_future.hpp>
#include <gtest/gtest.h>

#include "observability/metrics.hpp"
#include "record/batch_builder.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/segment.hpp"
#include "support/batches.hpp"
#include "support/temp_dir.hpp"

namespace rivet::broker {
namespace {

using namespace std::chrono_literals;
using test::make_numbered_batch;
using test::values_in;

constexpr std::uint32_t kReceiveLimit = 16U << 20U;

class BrokerTest : public ::testing::Test {
  protected:
    test::TempDir tmp_;
    BrokerConfig config_ = [this] {
        BrokerConfig c;
        c.data_dir = tmp_ / "data";
        c.create_data_dir = true;
        c.storage_threads = 3;
        c.partition.maintenance_interval = 1h;
        return c;
    }();
    std::unique_ptr<Broker> broker_;
    BrokerRecovery recovery_;

    void SetUp() override { reopen(); }

    void reopen() {
        if (broker_) {
            broker_->shutdown();
            broker_.reset();
        }
        recovery_ = BrokerRecovery{};
        auto b = Broker::open(config_, system_clock(), recovery_);
        ASSERT_TRUE(b.ok()) << b.error().to_string();
        broker_ = std::move(b).value();
        broker_->start();
    }

    template <typename T>
    std::future<T> spawn(asio::awaitable<T> coro) {
        return asio::co_spawn(broker_->blocking_executor(), std::move(coro), asio::use_future);
    }
    template <typename T>
    T run(asio::awaitable<T> coro) {
        return spawn(std::move(coro)).get();
    }

    TopicDescription create(const std::string& name, std::uint32_t partitions = 2,
                            catalog::TopicConfig config = {}) {
        auto r = run(broker_->create_topic(name, partitions, config));
        EXPECT_TRUE(r.ok()) << r.error().to_string();
        return r.ok() ? std::move(r).value() : TopicDescription{};
    }

    Result<AppendAck> publish(const std::string& topic, std::uint32_t partition,
                              std::uint32_t records, const std::string& prefix = "v") {
        return run(broker_->publish(topic, partition, make_numbered_batch(0, records, prefix)));
    }

    Result<FetchResult> fetch(const std::string& topic, std::uint32_t partition,
                              std::uint64_t offset, std::chrono::milliseconds wait = 0ms,
                              std::uint32_t max_bytes = 1U << 20U) {
        return run(broker_->fetch(topic, partition, offset, max_bytes, wait, kReceiveLimit));
    }
};

TEST_F(BrokerTest, PublishThenFetchRoundTrip) {
    const TopicDescription t = create("orders", 3);
    EXPECT_EQ(t.partitions.size(), 3U);
    const auto ack = publish("orders", 1, 4, "a");
    ASSERT_TRUE(ack.ok()) << ack.error().to_string();
    EXPECT_EQ(ack->base_offset, 0U);
    EXPECT_EQ(ack->level, AckLevel::durable);
    ASSERT_TRUE(publish("orders", 1, 2, "b").ok());

    const auto f = fetch("orders", 1, 0);
    ASSERT_TRUE(f.ok()) << f.error().to_string();
    EXPECT_EQ(f->high_watermark, 6U);
    EXPECT_EQ(values_in(f->batches),
              (std::vector<std::string>{"a-0", "a-1", "a-2", "a-3", "b-0", "b-1"}));
    EXPECT_TRUE(fetch("orders", 0, 0)->batches.empty()) << "partitions are independent";
}

TEST_F(BrokerTest, LongPollWakesWhenDataArrives) {
    create("events", 1);
    const auto started = std::chrono::steady_clock::now();
    auto pending = spawn(broker_->fetch("events", 0, 0, 1U << 20U, 10s, kReceiveLimit));
    std::this_thread::sleep_for(50ms);
    ASSERT_TRUE(publish("events", 0, 1).ok());
    const auto f = pending.get();
    ASSERT_TRUE(f.ok()) << f.error().to_string();
    EXPECT_EQ(values_in(f->batches).size(), 1U);
    EXPECT_LT(std::chrono::steady_clock::now() - started, 5s) << "woken by data, not deadline";
}

TEST_F(BrokerTest, LongPollReturnsEmptyAtDeadline) {
    create("quiet", 1);
    const auto started = std::chrono::steady_clock::now();
    const auto f = fetch("quiet", 0, 0, 150ms);
    ASSERT_TRUE(f.ok());
    EXPECT_TRUE(f->batches.empty());
    EXPECT_GE(std::chrono::steady_clock::now() - started, 150ms);
}

TEST_F(BrokerTest, FetchErrorsAndResponseLimit) {
    create("t", 1);
    ASSERT_TRUE(publish("t", 0, 100).ok());
    EXPECT_EQ(fetch("t", 0, 101).code(), ErrorCode::offset_out_of_range);
    EXPECT_EQ(fetch("t", 5, 0).code(), ErrorCode::unknown_partition);
    EXPECT_EQ(fetch("missing", 0, 0).code(), ErrorCode::unknown_topic);
    const auto small = run(broker_->fetch("t", 0, 0, 1U << 20U, 0ms, /*max_response_bytes=*/100));
    EXPECT_EQ(small.code(), ErrorCode::record_too_large);
}

TEST_F(BrokerTest, PublishValidation) {
    catalog::TopicConfig small;
    small.max_batch_bytes = 2048;
    create("strict", 1, small);
    Bytes corrupt = make_numbered_batch(0, 3);
    corrupt.back() ^= std::byte{1};
    EXPECT_EQ(run(broker_->publish("strict", 0, corrupt)).code(), ErrorCode::protocol_error);
    EXPECT_EQ(publish("strict", 0, 500).code(), ErrorCode::record_too_large)
        << "the topic's max_batch_bytes applies";
    EXPECT_EQ(run(broker_->publish("strict", 0, Bytes(10))).code(), ErrorCode::protocol_error);
    EXPECT_EQ(publish("strict", 3, 1).code(), ErrorCode::unknown_partition);
    EXPECT_EQ(fetch("strict", 0, 0)->high_watermark, 0U) << "nothing was appended";
}

TEST_F(BrokerTest, TopicsAndDataSurviveRestart) {
    create("durable", 2);
    ASSERT_TRUE(publish("durable", 0, 3).ok());
    ASSERT_TRUE(publish("durable", 1, 5).ok());
    const std::uint64_t incarnation = broker_->incarnation();
    reopen();
    EXPECT_EQ(broker_->incarnation(), incarnation + 1);
    EXPECT_EQ(recovery_.partitions_opened, 2U);
    EXPECT_EQ(recovery_.partitions_failed, 0U);
    const auto d = broker_->describe_topic("durable");
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(d->partitions[0].offsets.high_watermark, 3U);
    EXPECT_EQ(d->partitions[1].offsets.high_watermark, 5U);
    EXPECT_EQ(values_in(fetch("durable", 1, 0)->batches).size(), 5U);
    EXPECT_EQ(publish("durable", 1, 1)->base_offset, 5U);
}

TEST_F(BrokerTest, AddedPartitionsTakeRecordsAndSurviveARestart) {
    create("orders", 2);
    ASSERT_TRUE(publish("orders", 0, 3, "old").ok());
    EXPECT_EQ(publish("orders", 3, 1).code(), ErrorCode::unknown_partition);

    const auto grown = run(broker_->add_partitions("orders", 4));
    ASSERT_TRUE(grown.ok()) << grown.error().to_string();
    ASSERT_EQ(grown->partitions.size(), 4U);
    EXPECT_EQ(grown->info.partitions, 4U);
    EXPECT_EQ(grown->partitions[3].offsets.high_watermark, 0U) << "a new partition starts empty";
    const auto into_new = publish("orders", 3, 2, "new");
    ASSERT_TRUE(into_new.ok()) << into_new.error().to_string();
    EXPECT_EQ(values_in(fetch("orders", 0, 0)->batches),
              (std::vector<std::string>{"old-0", "old-1", "old-2"}))
        << "existing partitions are untouched";

    reopen();
    const auto described = broker_->describe_topic("orders");
    ASSERT_TRUE(described.ok());
    EXPECT_EQ(described->partitions.size(), 4U);
    EXPECT_EQ(values_in(fetch("orders", 3, 0)->batches),
              (std::vector<std::string>{"new-0", "new-1"}));
    EXPECT_EQ(recovery_.partitions_opened, 4U);
}

TEST_F(BrokerTest, PartitionsOnlyGrow) {
    create("orders", 3);
    EXPECT_EQ(run(broker_->add_partitions("orders", 3)).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(run(broker_->add_partitions("orders", 2)).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(run(broker_->add_partitions("orders", catalog::kMaxPartitionsPerTopic + 1)).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(run(broker_->add_partitions("missing", 4)).code(), ErrorCode::unknown_topic);
    EXPECT_EQ(broker_->describe_topic("orders")->partitions.size(), 3U);
}

TEST_F(BrokerTest, AddingPartitionsRebalancesSubscribedGroups) {
    create("orders", 2);
    const auto member = broker_->join_group("billing", "", {"orders"}, 10s);
    ASSERT_TRUE(member.ok()) << member.error().to_string();
    ASSERT_EQ(member->assignment.size(), 1U);
    EXPECT_EQ(member->assignment[0].partitions, (std::vector<std::uint32_t>{0, 1}));

    ASSERT_TRUE(run(broker_->add_partitions("orders", 3)).ok());
    // The member's generation is over; rejoining assigns the new partition.
    EXPECT_EQ(broker_->heartbeat("billing", member->member_id, member->generation).code(),
              ErrorCode::rebalance_required);
    const auto rejoined = broker_->join_group("billing", member->member_id, {"orders"}, 10s);
    ASSERT_TRUE(rejoined.ok()) << rejoined.error().to_string();
    EXPECT_GT(rejoined->generation, member->generation);
    ASSERT_EQ(rejoined->assignment.size(), 1U);
    EXPECT_EQ(rejoined->assignment[0].partitions, (std::vector<std::uint32_t>{0, 1, 2}));
    // A commit for the new partition is accepted.
    ASSERT_TRUE(publish("orders", 2, 1).ok());
    EXPECT_TRUE(run(broker_->commit_offsets("billing", rejoined->member_id, rejoined->generation,
                                            {{"orders", 2, 1, ""}}))
                    .ok());
    // Groups that do not subscribe to the topic keep their generation.
    create("audit", 1);
    const auto other = broker_->join_group("auditors", "", {"audit"}, 10s);
    ASSERT_TRUE(other.ok());
    ASSERT_TRUE(run(broker_->add_partitions("orders", 4)).ok());
    EXPECT_TRUE(broker_->heartbeat("auditors", other->member_id, other->generation).ok());
}

TEST_F(BrokerTest, ABackupDuringGrowthCapturesEveryJournaledPartition) {
    create("orders", 1);
    ASSERT_TRUE(publish("orders", 0, 2).ok());
    ASSERT_TRUE(run(broker_->add_partitions("orders", 3)).ok());
    ASSERT_TRUE(publish("orders", 2, 1).ok());
    const auto capture = broker_->capture_backup();
    ASSERT_TRUE(capture.ok()) << capture.error().to_string();
    ASSERT_EQ(capture->partitions.size(), 3U);
    EXPECT_EQ(capture->partitions[2].partition, 2U);
    EXPECT_EQ(capture->partitions[2].log.high_watermark, 1U) << "a served partition is pinned";
    EXPECT_FALSE(capture->partitions[2].log.segments.empty());
    EXPECT_EQ(capture->partitions[1].log.high_watermark, 0U);
}

// Growth publishes a new partition set while requests read the old one, and
// a deletion racing with growth must close every partition it opened. Run
// under TSan for the data-race half of the claim.
TEST_F(BrokerTest, GrowthIsSafeAgainstConcurrentRequestsAndDeletion) {
    create("busy", 1);
    std::atomic<bool> done{false};
    std::atomic<int> acked{0};
    std::thread publisher([&] {
        while (!done.load()) {
            if (publish("busy", 0, 1).ok()) {
                acked.fetch_add(1);
            }
        }
    });
    std::thread reader([&] {
        while (!done.load()) {
            (void)broker_->describe_topic("busy");
            (void)broker_->health();
            (void)broker_->list_topics("");
            (void)broker_->capture_backup();
        }
    });
    for (std::uint32_t n = 2; n <= 8; ++n) {
        ASSERT_TRUE(run(broker_->add_partitions("busy", n)).ok());
        ASSERT_TRUE(publish("busy", n - 1, 1).ok()) << "partition " << n - 1 << " serves at once";
    }
    done.store(true);
    publisher.join();
    reader.join();
    EXPECT_GT(acked.load(), 0);
    const auto f = fetch("busy", 0, 0, 0ms, 64U << 20U);
    ASSERT_TRUE(f.ok());
    EXPECT_EQ(f->high_watermark, static_cast<std::uint64_t>(acked.load()));

    for (int round = 0; round < 10; ++round) {
        const std::string name = "race-" + std::to_string(round);
        create(name, 1);
        auto grow = spawn(broker_->add_partitions(name, 6));
        auto remove = spawn(broker_->delete_topic(name));
        const auto grown = grow.get();
        const Status removed = remove.get();
        EXPECT_TRUE(removed.ok()) << removed.error().to_string();
        if (!grown.ok()) {
            EXPECT_TRUE(grown.code() == ErrorCode::topic_deleted
                        || grown.code() == ErrorCode::unknown_topic)
                << grown.error().to_string();
        }
        EXPECT_EQ(broker_->describe_topic(name).code(), ErrorCode::unknown_topic);
    }
    // Nothing of the deleted topics is left behind, open or on disk.
    reopen();
    EXPECT_EQ(broker_->list_topics("race-").size(), 0U);
    std::size_t topic_dirs = 0;
    for ([[maybe_unused]] const auto& entry :
         std::filesystem::directory_iterator(config_.data_dir / "topics")) {
        ++topic_dirs;
    }
    EXPECT_EQ(topic_dirs, 1U) << "only 'busy' remains";
}

TEST_F(BrokerTest, SecondBrokerCannotOwnTheDataDirectory) {
    BrokerRecovery rec;
    auto second = Broker::open(config_, system_clock(), rec);
    ASSERT_FALSE(second.ok());
    EXPECT_EQ(second.code(), ErrorCode::unavailable);
    EXPECT_NE(second.error().message().find("locked"), std::string::npos);
}

TEST_F(BrokerTest, DeleteTopicWakesWaitersAndAllowsRecreation) {
    create("doomed", 1);
    ASSERT_TRUE(publish("doomed", 0, 2).ok());
    auto waiter = spawn(broker_->fetch("doomed", 0, 2, 1U << 20U, 10s, kReceiveLimit));
    std::this_thread::sleep_for(50ms);
    ASSERT_TRUE(run(broker_->delete_topic("doomed")).ok());
    const auto woken = waiter.get();
    EXPECT_FALSE(woken.ok());
    EXPECT_TRUE(woken.code() == ErrorCode::topic_deleted
                || woken.code() == ErrorCode::unknown_topic)
        << woken.error().to_string();
    EXPECT_EQ(publish("doomed", 0, 1).code(), ErrorCode::unknown_topic);
    EXPECT_EQ(run(broker_->delete_topic("doomed")).code(), ErrorCode::unknown_topic);

    const TopicDescription again = create("doomed", 1);
    EXPECT_EQ(again.partitions[0].offsets.high_watermark, 0U) << "a new topic, new log";
    reopen();
    EXPECT_TRUE(broker_->describe_topic("doomed").ok());
}

TEST_F(BrokerTest, ListOffsets) {
    create("t", 1);
    ASSERT_TRUE(publish("t", 0, 10).ok());
    const auto earliest = run(broker_->list_offsets("t", 0, OffsetQuery::earliest, 0));
    const auto latest = run(broker_->list_offsets("t", 0, OffsetQuery::latest, 0));
    ASSERT_TRUE(earliest.ok() && latest.ok());
    EXPECT_EQ(earliest->offset, 0U);
    EXPECT_EQ(latest->offset, 10U);
    // make_numbered_batch timestamps records 1000, 1001, ...
    EXPECT_EQ(run(broker_->list_offsets("t", 0, OffsetQuery::timestamp, 0))->offset, 0U);
    EXPECT_FALSE(
        run(broker_->list_offsets("t", 0, OffsetQuery::timestamp, 99'999))->offset.has_value());
}

TEST_F(BrokerTest, GroupCommitsAreFencedBoundedAndDurable) {
    create("orders", 2);
    ASSERT_TRUE(publish("orders", 0, 10).ok());
    const auto a = broker_->join_group("billing", "", {"orders"}, 10s);
    ASSERT_TRUE(a.ok()) << a.error().to_string();
    ASSERT_EQ(a->assignment.size(), 1U);

    EXPECT_TRUE(run(broker_->commit_offsets("billing", a->member_id, a->generation,
                                            {{"orders", 0, 7, "m"}}))
                    .ok());
    EXPECT_EQ(run(broker_->commit_offsets("billing", a->member_id, a->generation,
                                          {{"orders", 0, 11, ""}}))
                  .code(),
              ErrorCode::offset_out_of_range)
        << "cannot commit past the high watermark";

    const auto b = broker_->join_group("billing", "", {"orders"}, 10s);
    ASSERT_TRUE(b.ok());
    EXPECT_EQ(
        run(broker_->commit_offsets("billing", a->member_id, a->generation, {{"orders", 0, 8, ""}}))
            .code(),
        ErrorCode::rebalance_required);

    reopen();
    const auto committed = broker_->fetch_committed_offsets("billing", {});
    ASSERT_TRUE(committed.ok());
    ASSERT_EQ(committed->size(), 1U);
    EXPECT_EQ((*committed)[0].offset, 7U);
    EXPECT_EQ((*committed)[0].metadata, "m");
    const auto one = broker_->fetch_committed_offsets("billing", {{"orders", 1}});
    ASSERT_TRUE(one.ok());
    EXPECT_FALSE((*one)[0].offset.has_value());
    EXPECT_EQ(broker_->heartbeat("billing", a->member_id, a->generation).code(),
              ErrorCode::unknown_member)
        << "membership does not survive a restart";
}

TEST_F(BrokerTest, HealthReportsFailedPartitions) {
    create("t", 2);
    ASSERT_TRUE(publish("t", 1, 50).ok());
    ASSERT_TRUE(publish("t", 1, 50).ok());
    EXPECT_TRUE(broker_->health().ready);
    const auto topic_id = broker_->describe_topic("t")->info.id;
    broker_->shutdown();
    broker_.reset();
    {
        // Damage a record in the middle of partition 1's only segment.
        auto f = io::posix_file_system()
                     .open(config_.data_dir / "topics" / std::to_string(topic_id) / "1"
                               / storage::segment_file_name(0),
                           io::OpenMode::read_write)
                     .value();
        ASSERT_TRUE(f->write_at(200, as_bytes("XXXX")).ok());
    }
    reopen();
    EXPECT_EQ(recovery_.partitions_failed, 1U);
    const HealthReport h = broker_->health();
    EXPECT_FALSE(h.ready);
    EXPECT_EQ(h.failed_partitions, 1U);
    ASSERT_EQ(h.not_ready_reasons.size(), 1U);
    EXPECT_NE(h.not_ready_reasons[0].find("t/1"), std::string::npos);
    EXPECT_EQ(publish("t", 1, 1).code(), ErrorCode::partition_unavailable);
    EXPECT_TRUE(publish("t", 0, 1).ok()) << "other partitions keep serving";
}

Bytes producer_batch(std::uint64_t id, std::uint32_t sequence, std::uint32_t records) {
    record::BatchBuilder b{record::BatchLimits{}};
    for (std::uint32_t i = 0; i < records; ++i) {
        const std::string v = "p" + std::to_string(sequence) + "-" + std::to_string(i);
        EXPECT_TRUE(b.add({.value = as_bytes(v), .timestamp_ms = 1000}).ok());
    }
    return b.finish(0, record::ProducerInfo{.producer_id = id, .base_sequence = sequence});
}

TEST_F(BrokerTest, DeduplicatesRetriedProducerBatches) {
    create("idem", 1);
    const ProducerIdentity producer = broker_->init_producer();
    EXPECT_EQ(producer.producer_id >> 32U, broker_->incarnation());
    EXPECT_NE(broker_->init_producer().producer_id, producer.producer_id);

    const auto first = run(broker_->publish("idem", 0, producer_batch(producer.producer_id, 0, 3)));
    ASSERT_TRUE(first.ok()) << first.error().to_string();
    const auto retry = run(broker_->publish("idem", 0, producer_batch(producer.producer_id, 0, 3)));
    ASSERT_TRUE(retry.ok()) << retry.error().to_string();
    EXPECT_EQ(retry->base_offset, first->base_offset);
    EXPECT_EQ(retry->level, AckLevel::durable);
    EXPECT_EQ(fetch("idem", 0, 0)->high_watermark, 3U) << "the retry appended nothing";

    ASSERT_TRUE(run(broker_->publish("idem", 0, producer_batch(producer.producer_id, 1, 2))).ok());
    EXPECT_EQ(run(broker_->publish("idem", 0, producer_batch(producer.producer_id, 5, 1))).code(),
              ErrorCode::invalid_argument)
        << "sequence gap";
    EXPECT_EQ(run(broker_->publish("idem", 0, producer_batch(424242, 3, 1))).code(),
              ErrorCode::unknown_producer);
}

TEST_F(BrokerTest, DeduplicationStateSurvivesRestartWithinTheActiveSegment) {
    create("idem", 1);
    const std::uint64_t id = broker_->init_producer().producer_id;
    ASSERT_TRUE(run(broker_->publish("idem", 0, producer_batch(id, 0, 2))).ok());
    ASSERT_TRUE(run(broker_->publish("idem", 0, producer_batch(id, 1, 2))).ok());
    reopen();
    const auto retry = run(broker_->publish("idem", 0, producer_batch(id, 1, 2)));
    ASSERT_TRUE(retry.ok()) << retry.error().to_string();
    EXPECT_EQ(retry->base_offset, 2U) << "recognised from the recovered active segment";
    EXPECT_EQ(fetch("idem", 0, 0)->high_watermark, 4U);
    EXPECT_TRUE(run(broker_->publish("idem", 0, producer_batch(id, 2, 1))).ok());
}

TEST_F(BrokerTest, ACleanRestartScansAlmostNothingOfTheActiveSegments) {
    create("big", 2);
    for (int i = 0; i < 200; ++i) {
        ASSERT_TRUE(run(broker_->publish("big", static_cast<std::uint32_t>(i % 2),
                                         make_numbered_batch(0, 20, std::string(40, 'x'))))
                        .ok());
    }
    reopen();
    EXPECT_EQ(recovery_.partitions_from_checkpoint, 2U);
    // At most one index interval and one batch per partition.
    EXPECT_LE(recovery_.active_bytes_scanned, 2U * (4096U + 2048U));
    EXPECT_EQ(fetch("big", 0, 0)->high_watermark, 2000U);
    EXPECT_EQ(fetch("big", 1, 0)->high_watermark, 2000U);
}

TEST_F(BrokerTest, DeduplicationStateSurvivesRestartThroughTheCheckpoint) {
    create("idem", 1);
    const std::uint64_t id = broker_->init_producer().producer_id;
    for (std::uint32_t seq = 0; seq < 3; ++seq) {
        ASSERT_TRUE(run(broker_->publish("idem", 0, producer_batch(id, seq, 2))).ok());
    }
    reopen();
    ASSERT_EQ(recovery_.partitions_from_checkpoint, 1U) << "the clean shutdown checkpointed";
    const auto retry = run(broker_->publish("idem", 0, producer_batch(id, 2, 2)));
    ASSERT_TRUE(retry.ok()) << retry.error().to_string();
    EXPECT_EQ(retry->base_offset, 4U) << "recognised from the checkpointed producer state";
    EXPECT_EQ(fetch("idem", 0, 0)->high_watermark, 6U);
}

TEST_F(BrokerTest, ALongPollInsideATrailingRepairGapWaitsForTheNextRecord) {
    create("gapped", 1);
    ASSERT_TRUE(run(broker_->publish("gapped", 0, make_numbered_batch(0, 4))).ok());
    broker_->shutdown();
    broker_.reset();
    // A repair lost offsets 4..9 at the end and keeps them from being reused
    // with an empty segment at 10 (ADR 0006).
    const std::filesystem::path partition = tmp_ / "data" / "topics" / "1" / "0";
    std::filesystem::remove(partition / storage::checkpoint_file_name(0));
    {
        auto file = io::posix_file_system().open(partition / storage::segment_file_name(10),
                                                 io::OpenMode::create_exclusive);
        ASSERT_TRUE(file.ok()) << file.error().to_string();
        ASSERT_TRUE(
            (*file)
                ->write_at(0, storage::encode_segment_header(storage::SegmentHeader{
                                  .base_offset = 10, .flags = storage::kSegmentFlagFollowsGap}))
                .ok());
    }
    reopen();
    ASSERT_EQ(broker_->describe_topic("gapped")->partitions[0].offsets.high_watermark, 10U);

    auto waiting = spawn(broker_->fetch("gapped", 0, 6, 1U << 20U, 5s, 1U << 24U));
    EXPECT_EQ(waiting.wait_for(200ms), std::future_status::timeout);
    // Parked on the notifier the whole time: a fetch that spun, re-reading
    // the empty gap until its deadline, would be registered only for an
    // instant per pass.
    obs::MetricsRegistry registry;
    registry.add_collector([this](obs::MetricsWriter& w) { broker_->collect_metrics(w); });
    for (int i = 0; i < 20; ++i) {
        EXPECT_NE(
            registry.render_prometheus().find("rivet_topic_parked_fetches{topic=\"gapped\"} 1\n"),
            std::string::npos)
            << "sample " << i;
        std::this_thread::sleep_for(5ms);
    }
    ASSERT_TRUE(run(broker_->publish("gapped", 0, make_numbered_batch(0, 1))).ok());
    const Result<FetchResult> fetched = waiting.get();
    ASSERT_TRUE(fetched.ok()) << fetched.error().to_string();
    EXPECT_EQ(test::offsets_in(fetched->batches), (std::vector<std::uint64_t>{10}));
}

// Publishes started in order on one executor (as a connection issues them)
// append in that order, although validation of each runs on the pool and
// larger batches take longer to validate.
TEST_F(BrokerTest, ConcurrentPublishesAppendInIssueOrder) {
    create("ordered", 1);
    asio::io_context io;
    constexpr int kPublishes = 60;
    std::vector<std::uint64_t> base(kPublishes, 0);
    std::atomic<int> failures{0};
    for (int i = 0; i < kPublishes; ++i) {
        // Alternate large and small batches so validation times differ.
        const std::uint32_t records = i % 2 == 0 ? 400 : 1;
        asio::co_spawn(io, broker_->publish("ordered", 0, make_numbered_batch(0, records)),
                       [&, i](const std::exception_ptr& e, const Result<AppendAck>& r) {
                           if (e || !r.ok()) {
                               ++failures;
                           } else {
                               base[static_cast<std::size_t>(i)] = r->base_offset;
                           }
                       });
    }
    io.run();
    EXPECT_EQ(failures.load(), 0);
    for (int i = 1; i < kPublishes; ++i) {
        EXPECT_LT(base[static_cast<std::size_t>(i - 1)], base[static_cast<std::size_t>(i)])
            << "publish " << i << " was appended before publish " << i - 1;
    }
}

TEST_F(BrokerTest, RejectedPublishDoesNotBlockLaterOnes) {
    create("ordered", 1);
    asio::io_context io;
    Bytes corrupt = make_numbered_batch(0, 2);
    corrupt.back() ^= std::byte{1};
    std::vector<ErrorCode> codes(3, ErrorCode::internal);
    std::vector<Bytes> batches{make_numbered_batch(0, 1), std::move(corrupt),
                               make_numbered_batch(0, 1)};
    for (std::size_t i = 0; i < batches.size(); ++i) {
        asio::co_spawn(
            io, broker_->publish("ordered", 0, std::move(batches[i])),
            [&, i](const std::exception_ptr&, const Result<AppendAck>& r) { codes[i] = r.code(); });
    }
    io.run();
    EXPECT_EQ(codes[0], ErrorCode::ok);
    EXPECT_EQ(codes[1], ErrorCode::protocol_error);
    EXPECT_EQ(codes[2], ErrorCode::ok) << "the released turn is skipped";
    EXPECT_EQ(fetch("ordered", 0, 0)->high_watermark, 2U);
}

TEST_F(BrokerTest, CancelledLongPollReturnsPromptlyAndUnregisters) {
    create("quiet", 1);
    asio::io_context io;
    asio::cancellation_signal cancel;
    std::optional<Result<FetchResult>> outcome;
    asio::co_spawn(io, broker_->fetch("quiet", 0, 0, 1U << 20U, 20s, kReceiveLimit),
                   asio::bind_cancellation_slot(
                       cancel.slot(), [&](const std::exception_ptr& e, Result<FetchResult> r) {
                           EXPECT_FALSE(e) << "cancellation must not throw out of fetch";
                           outcome = std::move(r);
                       }));
    asio::steady_timer later(io, 100ms);
    later.async_wait([&](const asio::error_code&) { cancel.emit(asio::cancellation_type::all); });
    const auto started = std::chrono::steady_clock::now();
    io.run();
    ASSERT_TRUE(outcome.has_value());
    EXPECT_EQ(outcome->code(), ErrorCode::cancelled);
    EXPECT_LT(std::chrono::steady_clock::now() - started, 5s);
    obs::MetricsRegistry registry;
    registry.add_collector([this](obs::MetricsWriter& w) { broker_->collect_metrics(w); });
    EXPECT_NE(registry.render_prometheus().find("rivet_topic_parked_fetches{topic=\"quiet\"} 0\n"),
              std::string::npos)
        << "the cancelled fetch left no registration behind";
}

TEST_F(BrokerTest, MetricsReportAcksSyncsAndConsumerLag) {
    create("t", 2);
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(publish("t", 0, 4).ok());
    }
    ASSERT_TRUE(publish("t", 1, 5).ok());
    ASSERT_TRUE(run(broker_->commit_offsets("g", "", 0, {{"t", 0, 2, ""}})).ok())
        << "manual commit into an empty group";
    obs::MetricsRegistry registry;
    registry.add_collector([this](obs::MetricsWriter& w) { broker_->collect_metrics(w); });
    const std::string text = registry.render_prometheus();
    const auto has = [&](const std::string& line) {
        return text.find(line + "\n") != std::string::npos;
    };
    EXPECT_TRUE(has("rivet_publish_acks_durable_total{topic=\"t\"} 4")) << text;
    EXPECT_TRUE(has("rivet_storage_sync_failures_total{topic=\"t\"} 0"));
    EXPECT_TRUE(has("rivet_topic_failed_partitions{topic=\"t\"} 0"));
    // Partition 0: HWM 12, committed 2. Partition 1 has no committed position.
    EXPECT_TRUE(has("rivet_consumer_group_lag_records{group=\"g\",topic=\"t\"} 10"));
    EXPECT_TRUE(has("rivet_ready 1"));
    EXPECT_NE(text.find("# TYPE rivet_storage_syncs_total counter"), std::string::npos);
    // Latency: every durable acknowledgement and every sync with data was timed.
    EXPECT_TRUE(has("rivet_publish_ack_seconds_count{level=\"durable\"} 4")) << text;
    EXPECT_TRUE(has("rivet_publish_ack_seconds_count{level=\"written\"} 0"));
    EXPECT_NE(text.find("# TYPE rivet_storage_sync_seconds histogram"), std::string::npos);
    const auto count_at = text.find("rivet_storage_sync_seconds_count ");
    ASSERT_NE(count_at, std::string::npos);
    EXPECT_GE(std::stoull(text.substr(count_at + 33)), 1U) << "at least one timed sync";
}

}  // namespace
}  // namespace rivet::broker
