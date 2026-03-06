#include "broker/partition_worker.hpp"

#include <filesystem>
#include <future>
#include <set>

#include <asio/co_spawn.hpp>
#include <asio/steady_timer.hpp>
#include <asio/thread_pool.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>
#include <gtest/gtest.h>

#include "support/batches.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::broker {
namespace {

using namespace std::chrono_literals;

class PartitionWorkerTest : public ::testing::Test {
  protected:
    test::TempDir dir_;
    test::FaultInjectionFileSystem fs_{io::posix_file_system()};
    test::ManualClock clock_;
    asio::thread_pool pool_{4};
    storage::PartitionConfig config_{.segment_bytes = 1U << 20U};
    PartitionWorkerOptions options_{};

    ~PartitionWorkerTest() override { pool_.join(); }

    std::shared_ptr<PartitionWorker> make_worker() {
        storage::PartitionRecovery rec;
        auto log = storage::PartitionLog::open(fs_, dir_.path(), config_, clock_, rec);
        EXPECT_TRUE(log.ok()) << log.error().to_string();
        return PartitionWorker::create(std::move(log).value(), pool_.get_executor(), options_);
    }

    template <typename T>
    T run(asio::awaitable<T> coro) {
        return asio::co_spawn(pool_, std::move(coro), asio::use_future).get();
    }

    static asio::awaitable<Result<AppendAck>> append(std::shared_ptr<PartitionWorker> w,
                                                     std::uint32_t records) {
        Bytes batch = test::make_numbered_batch(0, records);
        const record::BatchHeader header = test::header_of(batch);
        co_return co_await w->submit_append(std::move(batch), header);
    }

    void close(const std::shared_ptr<PartitionWorker>& w, ErrorCode reason) {
        run(w->close(reason));
    }
};

TEST_F(PartitionWorkerTest, DurableAppendIsVisibleWhenAcknowledged) {
    auto w = make_worker();
    const Result<AppendAck> ack = run(append(w, 3));
    ASSERT_TRUE(ack.ok()) << ack.error().to_string();
    EXPECT_EQ(ack->base_offset, 0U);
    EXPECT_EQ(ack->record_count, 3U);
    EXPECT_EQ(ack->level, AckLevel::durable);
    EXPECT_EQ(w->log().offsets().high_watermark, 3U) << "acknowledged implies visible";
    EXPECT_GE(fs_.count(test::FsOp::sync_data), 1U);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, ConcurrentAppendsShareSyncs) {
    auto w = make_worker();
    constexpr int kAppends = 200;
    std::vector<std::future<Result<AppendAck>>> futures;
    futures.reserve(kAppends);
    for (int i = 0; i < kAppends; ++i) {
        futures.push_back(asio::co_spawn(pool_, append(w, 2), asio::use_future));
    }
    std::set<std::uint64_t> bases;
    for (auto& f : futures) {
        const Result<AppendAck> ack = f.get();
        ASSERT_TRUE(ack.ok()) << ack.error().to_string();
        EXPECT_EQ(ack->level, AckLevel::durable);
        bases.insert(ack->base_offset);
    }
    ASSERT_EQ(bases.size(), static_cast<std::size_t>(kAppends));
    EXPECT_EQ(*bases.rbegin(), 2U * (kAppends - 1)) << "offsets are contiguous";
    EXPECT_EQ(w->log().offsets().high_watermark, 2U * kAppends);
    // Group commit: appends queued behind a pending sync share it.
    EXPECT_LT(fs_.count(test::FsOp::sync_data), static_cast<std::uint64_t>(kAppends));
    EXPECT_EQ(w->pending_appends(), 0U);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, FailedSyncNeverAcknowledges) {
    auto w = make_worker();
    ASSERT_TRUE(run(append(w, 1)).ok());
    fs_.add_rule(test::FaultRule{.op = test::FsOp::sync_data, .times = test::kEveryCall});

    const Result<AppendAck> failed = run(append(w, 4));
    ASSERT_FALSE(failed.ok());
    EXPECT_EQ(failed.code(), ErrorCode::storage_failure);
    EXPECT_EQ(w->log().offsets().high_watermark, 1U) << "the unsynced batch is never exposed";
    EXPECT_EQ(w->log().state(), storage::PartitionState::failed);
    EXPECT_EQ(run(append(w, 1)).code(), ErrorCode::partition_unavailable);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, OsBufferedAcknowledgesWithoutWaitingForASync) {
    config_.durability = storage::Durability::os_buffered;
    options_.os_buffered_sync_interval = std::chrono::hours(1);  // no background sync here
    auto w = make_worker();
    w->start();
    const std::uint64_t syncs_before = fs_.count(test::FsOp::sync_data);
    const Result<AppendAck> ack = run(append(w, 2));
    ASSERT_TRUE(ack.ok());
    EXPECT_EQ(ack->level, AckLevel::written);
    EXPECT_EQ(fs_.count(test::FsOp::sync_data), syncs_before) << "ack did not wait for a sync";
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, OsBufferedDataIsSyncedInTheBackground) {
    config_.durability = storage::Durability::os_buffered;
    options_.os_buffered_sync_interval = 20ms;
    auto w = make_worker();
    w->start();
    const std::uint64_t syncs_before = fs_.count(test::FsOp::sync_data);
    ASSERT_TRUE(run(append(w, 2)).ok());
    // The background loop bounds the loss window.
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (fs_.count(test::FsOp::sync_data) == syncs_before
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(5ms);
    }
    EXPECT_GT(fs_.count(test::FsOp::sync_data), syncs_before);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, ClosedWorkerRejectsAppendsWithReason) {
    auto w = make_worker();
    close(w, ErrorCode::topic_deleted);
    EXPECT_EQ(run(append(w, 1)).code(), ErrorCode::topic_deleted);
    close(w, ErrorCode::unavailable);  // idempotent; first reason wins
    EXPECT_EQ(run(append(w, 1)).code(), ErrorCode::topic_deleted);
}

TEST_F(PartitionWorkerTest, PendingByteLimitRejectsInsteadOfQueueing) {
    options_.max_pending_bytes = 100;
    auto w = make_worker();
    const Result<AppendAck> r = run(append(w, 20));  // well over 100 bytes
    ASSERT_FALSE(r.ok());
    EXPECT_EQ(r.code(), ErrorCode::resource_exhausted);
    EXPECT_EQ(w->pending_appends(), 0U) << "a rejected append releases its admission";
    EXPECT_EQ(w->log().offsets().log_end_offset, 0U);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, NotifierWakesWaiterWhenDataArrives) {
    auto w = make_worker();
    asio::io_context io;
    auto timer = std::make_shared<asio::steady_timer>(io, 30s);
    auto reg = w->notifier().add(0, timer);
    std::atomic<bool> woken{false};
    timer->async_wait(
        [&](const asio::error_code& ec) { woken = ec == asio::error::operation_aborted; });
    std::thread io_thread([&] { io.run(); });
    ASSERT_TRUE(run(append(w, 1)).ok());
    io_thread.join();  // returns once the cancelled wait has completed
    EXPECT_TRUE(woken.load()) << "the wait ended by notification, not by its 30 s deadline";
    w->notifier().remove(reg);
    EXPECT_EQ(w->notifier().waiting(), 0U);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, MaintenanceAppliesRetention) {
    config_.segment_bytes = 2048;
    options_.retention = storage::RetentionPolicy{.retention_bytes = 2048};
    auto w = make_worker();
    for (int i = 0; i < 40; ++i) {
        ASSERT_TRUE(run(append(w, 10)).ok());
    }
    const std::size_t segments = w->log().segment_count();
    ASSERT_GT(segments, 3U);
    const MaintenanceReport report = run(w->run_maintenance());
    EXPECT_TRUE(report.errors.empty());
    EXPECT_GT(report.segments_removed, 0U);
    EXPECT_EQ(w->log().segment_count(), segments - report.segments_removed);
    EXPECT_GT(w->log().offsets().log_start_offset, 0U);
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, MaintenanceCheckpointsOnceEnoughDurableBytesAccumulate) {
    options_.checkpoint_bytes = 2048;
    auto w = make_worker();
    const std::filesystem::path checkpoint = dir_.path() / storage::checkpoint_file_name(0);
    ASSERT_TRUE(run(append(w, 3)).ok());
    EXPECT_FALSE(run(w->run_maintenance()).checkpoint_written) << "not enough bytes yet";
    EXPECT_FALSE(std::filesystem::exists(checkpoint));
    for (int i = 0; i < 40; ++i) {
        ASSERT_TRUE(run(append(w, 3)).ok());
    }
    const MaintenanceReport report = run(w->run_maintenance());
    EXPECT_TRUE(report.checkpoint_written) << ::testing::PrintToString(report.errors);
    EXPECT_TRUE(std::filesystem::exists(checkpoint));
    EXPECT_EQ(w->counters().checkpoints_written.load(), 1U);
    EXPECT_FALSE(run(w->run_maintenance()).checkpoint_written) << "nothing new since";
    close(w, ErrorCode::unavailable);
}

TEST_F(PartitionWorkerTest, OrderlyCloseCheckpointsWhateverIsNew) {
    options_.checkpoint_bytes = 1U << 30U;  // never reached by maintenance
    auto w = make_worker();
    ASSERT_TRUE(run(append(w, 3)).ok());
    close(w, ErrorCode::unavailable);
    EXPECT_EQ(w->counters().checkpoints_written.load(), 1U);
    EXPECT_TRUE(std::filesystem::exists(dir_.path() / storage::checkpoint_file_name(0)));
}

TEST_F(PartitionWorkerTest, ADeletedTopicIsNotCheckpointed) {
    auto w = make_worker();
    ASSERT_TRUE(run(append(w, 3)).ok());
    close(w, ErrorCode::topic_deleted);
    EXPECT_EQ(w->counters().checkpoints_written.load(), 0U);
}

TEST_F(PartitionWorkerTest, CheckpointsCanBeDisabled) {
    options_.checkpoint_bytes = 0;
    auto w = make_worker();
    for (int i = 0; i < 40; ++i) {
        ASSERT_TRUE(run(append(w, 3)).ok());
    }
    EXPECT_FALSE(run(w->run_maintenance()).checkpoint_written);
    close(w, ErrorCode::unavailable);
    EXPECT_FALSE(std::filesystem::exists(dir_.path() / storage::checkpoint_file_name(0)));
}

}  // namespace
}  // namespace rivet::broker
