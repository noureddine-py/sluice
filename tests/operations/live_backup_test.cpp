// Online backup of a running Broker (operations::backup_live): the result
// verifies and restores like an offline backup, captures a consistent
// boundary while publishes and offset commits continue, and refuses what it
// cannot back up faithfully.

#include <atomic>
#include <chrono>
#include <fstream>
#include <map>
#include <thread>

#include <asio/co_spawn.hpp>
#include <asio/use_future.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "base/clock.hpp"
#include "broker/broker.hpp"
#include "operations/backup.hpp"
#include "operations/fixture.hpp"
#include "operations/verify.hpp"
#include "record/batch_builder.hpp"
#include "storage/repair.hpp"
#include "support/batches.hpp"
#include "support/temp_dir.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;
using ::testing::HasSubstr;

template <typename T>
T run(broker::Broker& b, asio::awaitable<T> coro) {
    return asio::co_spawn(b.blocking_executor(), std::move(coro), asio::use_future).get();
}

Bytes batch_of(const std::string& prefix, int n) {
    record::BatchBuilder builder{record::BatchLimits{}};
    const std::string value = prefix + "-" + std::to_string(n) + "-" + std::string(60, 'y');
    EXPECT_TRUE(
        builder.add({.value = as_bytes(value), .timestamp_ms = system_clock().wall_time_ms()})
            .ok());
    return builder.finish();
}

class LiveBackupTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-live-backup"};
    fs::path root_ = tmp_ / "data";
    fs::path backup_ = tmp_ / "backup";
    fs::path restored_ = tmp_ / "restored";
    std::unique_ptr<broker::Broker> broker_;

    void SetUp() override { test::copy_template(root_); }
    void TearDown() override { stop(); }

    void start() {
        broker::BrokerConfig c;
        c.data_dir = root_;
        c.storage_threads = 2;
        c.catalog.snapshot_after_bytes = 2048;
        c.catalog.metadata_segment_bytes = 1024;
        c.partition.maintenance_interval = 20ms;
        broker::BrokerRecovery recovery;
        auto opened = broker::Broker::open(c, system_clock(), recovery);
        ASSERT_TRUE(opened.ok()) << opened.error().to_string();
        broker_ = std::move(opened).value();
        broker_->start();
    }

    void stop() {
        if (broker_) {
            broker_->shutdown();
            broker_.reset();
        }
    }

    BackupOutcome backup() {
        auto out = backup_live(fs_, *broker_, backup_, system_clock());
        EXPECT_TRUE(out.ok()) << out.error().to_string();
        EXPECT_TRUE(out.ok() && out->completed);
        return out.ok() ? std::move(out).value() : BackupOutcome{};
    }

    void verify_and_restore() {
        const auto check = verify_backup(fs_, backup_);
        ASSERT_TRUE(check.ok()) << check.error().to_string();
        ASSERT_TRUE(check->ok()) << ::testing::PrintToString(check->findings.size());
        const auto restored = restore_backup(fs_, backup_, restored_);
        ASSERT_TRUE(restored.ok()) << restored.error().to_string();
        ASSERT_TRUE(restored->completed);
        const auto verified = verify_data_directory(fs_, restored_, {});
        ASSERT_TRUE(verified.ok()) << verified.error().to_string();
        EXPECT_TRUE(verified->clean()) << render_text(*verified);
    }
};

TEST_F(LiveBackupTest, QuietBrokerRestoresToTheSameState) {
    start();
    const BackupOutcome out = backup();
    EXPECT_EQ(out.manifest.topics.size(), 4U);
    EXPECT_EQ(out.manifest.partitions.size(), 5U);
    stop();
    verify_and_restore();
    EXPECT_EQ(test::read_logical_state(restored_), test::read_logical_state(root_));
}

TEST_F(LiveBackupTest, BackupWhileWritingCapturesAConsistentBoundary) {
    start();
    std::atomic<bool> running{true};
    std::atomic<int> published{0};
    std::thread writer([&] {
        const auto member = broker_->join_group("live", "", {"orders"}, 10s);
        ASSERT_TRUE(member.ok());
        for (int i = 0; running.load(); ++i) {
            const auto ack = run(*broker_, broker_->publish("orders", 0, batch_of("w", i)));
            ASSERT_TRUE(ack.ok()) << ack.error().to_string();
            ++published;
            // Commit what was just acknowledged: the position may run right
            // up to the high watermark.
            ASSERT_TRUE(
                run(*broker_, broker_->commit_offsets("live", member->member_id, member->generation,
                                                      {{"orders", 0, ack->base_offset + 1, "pos"}}))
                    .ok());
        }
    });
    while (published.load() < 20) {
        std::this_thread::sleep_for(1ms);
    }
    const BackupOutcome out = backup();
    while (published.load() < 60) {
        std::this_thread::sleep_for(1ms);
    }
    running = false;
    writer.join();
    stop();

    verify_and_restore();
    const test::LogicalState source = test::read_logical_state(root_);
    const test::LogicalState copy = test::read_logical_state(restored_);
    EXPECT_EQ(copy.topics, source.topics);
    for (const auto& [key, partition] : copy.partitions) {
        const auto& later = source.partitions.at(key);
        SCOPED_TRACE(key.first + "/" + std::to_string(key.second));
        // Never ahead of what the source went on to hold; retention may have
        // moved the source's log start on since.
        EXPECT_LE(partition.log_start_offset, later.log_start_offset);
        EXPECT_LE(partition.high_watermark, later.high_watermark);
        // Every copied offset the source still holds is the same record.
        const auto records = [](const Bytes& batches) {
            const std::vector<std::uint64_t> offsets = test::offsets_in(batches);
            const std::vector<std::string> values = test::values_in(batches);
            std::map<std::uint64_t, std::string> by_offset;
            for (std::size_t i = 0; i < offsets.size(); ++i) {
                by_offset.emplace(offsets[i], values[i]);
            }
            return by_offset;
        };
        const auto copied = records(partition.batches);
        const auto current = records(later.batches);
        std::size_t compared = 0;
        for (const auto& [offset, value] : copied) {
            EXPECT_GE(offset, partition.log_start_offset);
            EXPECT_LT(offset, partition.high_watermark);
            if (offset >= later.log_start_offset) {
                ASSERT_TRUE(current.contains(offset)) << offset;
                EXPECT_EQ(current.at(offset), value) << offset;
                ++compared;
            }
        }
        EXPECT_GT(compared, 0U);
    }
    // The capture ran while writes continued, so orders/0 has some but not
    // all of them; every committed position is within the copied records.
    const auto& orders0 = copy.partitions.at({"orders", 0});
    EXPECT_LT(orders0.high_watermark, source.partitions.at({"orders", 0}).high_watermark);
    for (const auto& [key, position] : copy.positions) {
        const auto& [group, topic, partition] = key;
        EXPECT_LE(position.first, copy.partitions.at({topic, partition}).high_watermark)
            << group << " " << topic << "/" << partition;
    }
    EXPECT_GT(out.bytes, 0U);
}

TEST_F(LiveBackupTest, RefusesADestinationInsideTheDataDirectory) {
    start();
    const auto inside = backup_live(fs_, *broker_, root_ / "backup", system_clock());
    EXPECT_EQ(inside.code(), ErrorCode::invalid_argument);
    EXPECT_FALSE(fs::exists(root_ / "backup"));
    fs::create_directories(backup_);
    EXPECT_EQ(backup_live(fs_, *broker_, backup_, system_clock()).code(),
              ErrorCode::already_exists);
}

TEST_F(LiveBackupTest, RefusesWhileAPartitionIsFailed) {
    // An interrupted repair keeps orders/0 offline (ADR 0006).
    std::ofstream(test::partition_dir(root_, 1, 0) / std::string(storage::kRepairIntentName))
        << "pending";
    start();
    const auto out = backup_live(fs_, *broker_, backup_, system_clock());
    ASSERT_FALSE(out.ok());
    EXPECT_EQ(out.code(), ErrorCode::partition_unavailable);
    EXPECT_THAT(out.error().message(), HasSubstr("orders/0"));
    EXPECT_FALSE(fs::exists(backup_ / "MANIFEST"));
}

TEST_F(LiveBackupTest, ATopicDeletedAfterTheCaptureIsStillCopiedWhole) {
    start();
    const auto capture = broker_->capture_backup();
    ASSERT_TRUE(capture.ok()) << capture.error().to_string();
    std::uint64_t pinned_bytes = 0;
    for (const auto& p : capture->partitions) {
        if (p.topic_id == 1) {
            for (const auto& seg : p.log.segments) {
                pinned_bytes += seg.length;
            }
        }
    }
    ASSERT_TRUE(run(*broker_, broker_->delete_topic("orders")).ok());
    // The files are gone from the data directory; the pins still read them.
    EXPECT_FALSE(fs::exists(test::partition_dir(root_, 1, 0)));
    std::uint64_t readable = 0;
    for (const auto& p : capture->partitions) {
        if (p.topic_id != 1) {
            continue;
        }
        for (const auto& seg : p.log.segments) {
            Bytes buf(seg.length);
            ASSERT_TRUE(seg.segment->read_raw(0, buf).ok());
            readable += buf.size();
        }
    }
    EXPECT_EQ(readable, pinned_bytes);
}

}  // namespace
}  // namespace rivet::operations
