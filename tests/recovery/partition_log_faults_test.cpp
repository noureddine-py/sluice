// Targeted storage faults against a real PartitionLog: each test injects one
// failure the delivery contract names (sections 3, 8, 10) and checks both the
// in-process reaction and what a restart on the real file system recovers.

#include <algorithm>
#include <format>
#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "recovery/partition_workload.hpp"
#include "storage/partition_log.hpp"
#include "support/batches.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using storage::Durability;
using storage::PartitionLog;
using storage::PartitionOffsets;
using storage::PartitionState;
using storage::segment_file_name;
using ::testing::ElementsAre;
using ::testing::IsEmpty;
using ::testing::Pair;

class PartitionLogFaultTest : public ::testing::Test {
  protected:
    io::FileSystem& real_ = io::posix_file_system();
    FaultInjectionFileSystem faulty_{real_};
    TempDir dir_{"rivet-recovery"};
    ManualClock clock_;
    storage::PartitionConfig config_{.segment_bytes = 1024, .index_interval_bytes = 256};
    AcknowledgementModel model_{Durability::fsync};

    std::unique_ptr<PartitionLog> open_faulty() {
        storage::PartitionRecovery recovery;
        auto log = PartitionLog::open(faulty_, dir_.path(), config_, clock_, recovery);
        EXPECT_TRUE(log.ok()) << log.error().to_string();
        return std::move(log).value();
    }

    // One batch of `count` records named "<tag>-<i>", fed through the model.
    Result<storage::AppendResult> append(PartitionLog& log, const std::string& tag,
                                         std::size_t count = 2, std::size_t padding = 40) {
        std::vector<std::string> values;
        for (std::size_t i = 0; i < count; ++i) {
            values.push_back(std::format("{}-{}-", tag, i) + std::string(padding, 'p'));
        }
        Bytes batch = make_batch(0, values, clock_.wall_time_ms());
        const PartitionOffsets before = log.offsets();
        model_.before_append(before.log_end_offset, values);
        Result<storage::AppendResult> result = log.append(batch, header_of(batch));
        model_.after_append(result, log, before.log_end_offset, values, before);
        return result;
    }

    Status sync(PartitionLog& log) {
        const PartitionOffsets before = log.offsets();
        Status status = log.sync();
        model_.after_sync(status, log, before);
        return status;
    }

    std::uint64_t file_size(const fs::path& path) {
        return real_.open(path, io::OpenMode::read_only).value()->size().value();
    }

    // What a restarted process finds, checked against everything acknowledged.
    std::unique_ptr<PartitionLog> restart(storage::PartitionRecovery* recovery = nullptr) {
        auto log = reopen_partition(dir_.path(), config_, clock_, recovery);
        if (log != nullptr) {
            model_.verify_recovered(*log);
        }
        EXPECT_THAT(leftover_files(dir_.path()), IsEmpty());
        return log;
    }
};

TEST_F(PartitionLogFaultTest, FailedSyncFailsThePartitionAndExposesNothing) {
    auto log = open_faulty();
    ASSERT_TRUE(append(*log, "acked").ok());
    ASSERT_TRUE(sync(*log).ok());
    const PartitionOffsets acked = log->offsets();
    ASSERT_EQ(acked.high_watermark, 2U);

    ASSERT_TRUE(append(*log, "doomed").ok());
    const auto rule = faulty_.add_rule({.op = FsOp::sync_data, .path_contains = ".log"});
    const std::uint64_t syncs_before = faulty_.count(FsOp::sync_data);
    const Status failed = sync(*log);
    EXPECT_EQ(failed.code(), ErrorCode::storage_failure);
    EXPECT_EQ(faulty_.times_fired(rule), 1U);

    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 2, 4})) << "the HWM did not advance";
    EXPECT_EQ(log->read(0, 4096).code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(append(*log, "after").code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(sync(*log).code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(log->roll_if_due().code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(log->apply_retention({.retention_bytes = 0}).code(),
              ErrorCode::partition_unavailable);
    EXPECT_EQ(faulty_.count(FsOp::sync_data), syncs_before + 1)
        << "a failed fdatasync is never retried";
    log.reset();

    // The doomed batch reached the page cache, so a restart may keep it: its
    // outcome was reported as unknown (storage_failure), never as success.
    auto reopened = restart();
    ASSERT_NE(reopened, nullptr);
    EXPECT_GE(reopened->offsets().high_watermark, 2U);
}

TEST_F(PartitionLogFaultTest, ShortWriteIsUndoneAndThePartitionStaysHealthy) {
    auto log = open_faulty();
    ASSERT_TRUE(append(*log, "a").ok());
    ASSERT_TRUE(sync(*log).ok());
    const fs::path active = dir_ / segment_file_name(0);
    const std::uint64_t size_before = file_size(active);

    const auto rule = faulty_.add_rule({.op = FsOp::write_at, .short_write = 50});
    EXPECT_EQ(append(*log, "torn").code(), ErrorCode::io_error);
    EXPECT_EQ(faulty_.times_fired(rule), 1U);
    EXPECT_EQ(log->state(), PartitionState::healthy);
    EXPECT_EQ(file_size(active), size_before) << "the partial batch was truncated away";
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 2, 2}));

    ASSERT_TRUE(append(*log, "b").ok());
    ASSERT_TRUE(sync(*log).ok());
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 4, 4})) << "b took the offsets torn gave up";
    log.reset();

    auto reopened = restart();
    ASSERT_NE(reopened, nullptr);
    const auto records = read_visible(*reopened);
    ASSERT_EQ(records.size(), 4U);
    EXPECT_TRUE(records[2].second.starts_with("b-0-"));
}

TEST_F(PartitionLogFaultTest, NoSpaceMidBatchIsUndoneAndThePartitionStaysHealthy) {
    auto log = open_faulty();
    ASSERT_TRUE(append(*log, "a").ok());
    ASSERT_TRUE(sync(*log).ok());
    const fs::path active = dir_ / segment_file_name(0);
    const std::uint64_t size_before = file_size(active);

    faulty_.set_space_budget(30);  // less than one batch: some bytes land, then ENOSPC
    EXPECT_EQ(append(*log, "full").code(), ErrorCode::no_space);
    EXPECT_EQ(log->state(), PartitionState::healthy);
    EXPECT_EQ(file_size(active), size_before);

    faulty_.set_space_budget(0);  // ENOSPC before any byte is accepted
    EXPECT_EQ(append(*log, "still-full").code(), ErrorCode::no_space);
    EXPECT_EQ(log->state(), PartitionState::healthy);
    EXPECT_TRUE(sync(*log).ok()) << "nothing unsynced, so the partition remains usable";

    faulty_.clear_space_budget();
    ASSERT_TRUE(append(*log, "b").ok());
    ASSERT_TRUE(sync(*log).ok());
    log.reset();

    auto reopened = restart();
    ASSERT_NE(reopened, nullptr);
    EXPECT_EQ(reopened->offsets(), (PartitionOffsets{0, 4, 4}));
}

TEST_F(PartitionLogFaultTest, FailedTruncateAfterAFailedWriteFailsThePartition) {
    auto log = open_faulty();
    ASSERT_TRUE(append(*log, "a").ok());
    ASSERT_TRUE(sync(*log).ok());

    faulty_.add_rule({.op = FsOp::write_at, .short_write = 50});
    faulty_.add_rule({.op = FsOp::truncate});
    const auto failed = append(*log, "torn");
    EXPECT_EQ(failed.code(), ErrorCode::storage_failure) << failed.error().to_string();
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_EQ(log->read(0, 4096).code(), ErrorCode::partition_unavailable);
    log.reset();

    storage::PartitionRecovery recovery;
    auto reopened = restart(&recovery);
    ASSERT_NE(reopened, nullptr);
    EXPECT_EQ(recovery.truncated_bytes, 50U) << "the torn tail is cut back at startup";
    EXPECT_EQ(reopened->offsets(), (PartitionOffsets{0, 2, 2}));
}

// Faults during a segment roll. The active segment is filled with synced
// batches until the next batch of the same shape cannot fit, so the append of
// that batch is the one that rolls.
constexpr std::size_t kRollRecords = 6;
constexpr std::size_t kRollPadding = 60;

std::size_t roll_batch_size() {
    std::vector<std::string> values;
    for (std::size_t i = 0; i < kRollRecords; ++i) {
        values.push_back(std::format("fill-{}-", i) + std::string(kRollPadding, 'p'));
    }
    return make_batch(0, values).size();
}

struct RollFault {
    const char* name;
    FaultRule rule;  // path_contains "<new>" stands for the segment the roll creates
    bool fails_partition;
};

class RollFaultTest : public PartitionLogFaultTest,
                      public ::testing::WithParamInterface<RollFault> {
  protected:
    // Returns the base offset the next segment will have.
    std::uint64_t fill_first_segment(PartitionLog& log) {
        while (log.size_bytes() + roll_batch_size() <= config_.segment_bytes) {
            EXPECT_TRUE(append(log, "fill", kRollRecords, kRollPadding).ok());
            EXPECT_TRUE(sync(log).ok());
        }
        EXPECT_EQ(log.segment_count(), 1U);
        return log.offsets().log_end_offset;
    }
};

TEST_P(RollFaultTest, RollFailureLeavesARecoverableLog) {
    auto log = open_faulty();
    const std::uint64_t next_base = fill_first_segment(*log);
    FaultRule rule = GetParam().rule;
    if (rule.path_contains == "<new>") {
        rule.path_contains = segment_file_name(next_base);
    }
    const auto armed = faulty_.add_rule(rule);
    const auto result = append(*log, "roll", kRollRecords, kRollPadding);
    EXPECT_EQ(faulty_.times_fired(armed), 1U) << "the fault hit the roll";
    if (GetParam().fails_partition) {
        EXPECT_EQ(result.code(), ErrorCode::storage_failure);
        EXPECT_EQ(log->state(), PartitionState::failed);
        EXPECT_EQ(log->read(0, 1024).code(), ErrorCode::partition_unavailable);
    } else {
        EXPECT_TRUE(result.ok()) << result.error().to_string();
        EXPECT_EQ(log->segment_count(), 2U);
        EXPECT_TRUE(sync(*log).ok());
    }
    log.reset();

    storage::PartitionRecovery recovery;
    auto reopened = restart(&recovery);
    ASSERT_NE(reopened, nullptr);
    if (!GetParam().fails_partition) {
        EXPECT_EQ(recovery.indexes_rebuilt, 1U) << "the missing index is rebuilt from the log";
    }
}

INSTANTIATE_TEST_SUITE_P(
    Faults, RollFaultTest,
    ::testing::Values(
        RollFault{
            "SealSyncFails", {.op = FsOp::sync_data, .path_contains = segment_file_name(0)}, true},
        RollFault{"NewSegmentCreateFails", {.op = FsOp::open, .path_contains = "<new>"}, true},
        RollFault{"NewSegmentHeaderWriteFails",
                  {.op = FsOp::write_at, .path_contains = "<new>", .code = ErrorCode::no_space},
                  true},
        RollFault{"NewSegmentHeaderSyncFails", {.op = FsOp::sync, .path_contains = "<new>"}, true},
        // The first directory sync of a roll belongs to the sealed segment's
        // atomic index write; the second makes the new segment's entry durable.
        RollFault{"DirectorySyncFails", {.op = FsOp::sync_directory, .nth = 2}, true},
        RollFault{"IndexWriteFailsWithoutFailingThePartition",
                  {.op = FsOp::open, .path_contains = ".idx.tmp"},
                  false}),
    [](const ::testing::TestParamInfo<RollFault>& param) { return std::string(param.param.name); });

// Contract section 3, state 4: a new segment and its directory entry are
// synced before the first batch in it is written (and so before it can be
// acknowledged), and the old segment is durable before the new one exists.
TEST_F(PartitionLogFaultTest, RollOrdersItsDurabilityBarriers) {
    auto log = open_faulty();
    while (log->size_bytes() + roll_batch_size() <= config_.segment_bytes) {
        ASSERT_TRUE(append(*log, "fill", kRollRecords, kRollPadding).ok());
    }
    const std::string fresh = segment_file_name(log->offsets().log_end_offset);
    const std::string sealed = segment_file_name(0);

    // Never-matching rules: they only record the calls, in order.
    std::vector<std::string> trace;
    for (const FsOp op :
         {FsOp::open, FsOp::write_at, FsOp::sync, FsOp::sync_data, FsOp::sync_directory}) {
        faulty_.add_rule({.op = op, .path_matches = [&trace, op](const fs::path& p) {
                              trace.push_back(
                                  std::format("{} {}", to_string(op), p.filename().string()));
                              return false;
                          }});
    }
    ASSERT_TRUE(append(*log, "roll", kRollRecords, kRollPadding).ok());
    faulty_.clear_rules();
    ASSERT_EQ(log->segment_count(), 2U);

    const auto first = [&](const std::string& event) {
        const auto it = std::find(trace.begin(), trace.end(), event);
        EXPECT_NE(it, trace.end()) << "missing " << event;
        return std::distance(trace.begin(), it);
    };
    const auto last = [&](const std::string& event) {
        const auto it = std::find(trace.rbegin(), trace.rend(), event);
        EXPECT_NE(it, trace.rend()) << "missing " << event;
        return std::distance(trace.begin(), it.base()) - 1;
    };
    const std::string dir_name = dir_.path().filename().string();
    EXPECT_LT(first("sync_data " + sealed), first("open " + fresh)) << "sealed before created";
    EXPECT_LT(first("open " + fresh), first("sync " + fresh)) << "header synced";
    EXPECT_LT(first("sync " + fresh), last("sync_directory " + dir_name))
        << "directory entry synced after the header";
    EXPECT_LT(last("sync_directory " + dir_name), last("write_at " + fresh))
        << "the batch is written only after the new segment is durable: "
        << ::testing::PrintToString(trace);
}

// Retention renames a segment to *.deleted before unlinking it. A crash in
// between leaves the renamed file; startup removes it, and the log starts at
// the first segment that retention kept.
TEST_F(PartitionLogFaultTest, CrashDuringRetentionLeavesNothingBehind) {
    auto log = open_faulty();
    std::vector<std::uint64_t> bases{0};
    while (log->segment_count() < 3) {
        const std::uint64_t leo = log->offsets().log_end_offset;
        const std::size_t segments = log->segment_count();
        ASSERT_TRUE(append(*log, "fill", kRollRecords, kRollPadding).ok());
        ASSERT_TRUE(sync(*log).ok());
        if (log->segment_count() > segments) {
            bases.push_back(leo);
        }
    }
    faulty_.add_rule({.op = FsOp::remove_file, .path_contains = ".deleted", .crash = true});
    const auto retained = log->apply_retention({.remove_before_offset = bases[1]});
    ASSERT_TRUE(retained.ok()) << retained.error().to_string();
    EXPECT_EQ(retained->segments_removed, 1U);
    EXPECT_FALSE(retained->errors.empty()) << "the unlink was interrupted";
    model_.after_retention(*log);
    EXPECT_EQ(log->offsets().log_start_offset, bases[1]);
    ASSERT_THAT(leftover_files(dir_.path()), ElementsAre(segment_file_name(0) + ".deleted"));
    log.reset();

    storage::PartitionRecovery recovery;
    auto reopened = restart(&recovery);
    ASSERT_NE(reopened, nullptr);
    EXPECT_GE(recovery.files_removed, 1U);
    EXPECT_EQ(reopened->offsets().log_start_offset, bases[1]);
}

// os_buffered acknowledges at the write; a failed background sync still
// fails the partition, and a restart keeps every written record.
TEST_F(PartitionLogFaultTest, OsBufferedFailedSyncKeepsWrittenRecordsAcrossRestart) {
    config_.durability = Durability::os_buffered;
    model_ = AcknowledgementModel(Durability::os_buffered);
    auto log = open_faulty();
    ASSERT_TRUE(append(*log, "w1").ok());
    ASSERT_TRUE(append(*log, "w2").ok());
    EXPECT_EQ(log->offsets().high_watermark, 4U) << "written records are visible";
    faulty_.add_rule({.op = FsOp::sync_data});
    EXPECT_EQ(sync(*log).code(), ErrorCode::storage_failure);
    EXPECT_EQ(log->state(), PartitionState::failed);
    log.reset();

    auto reopened = restart();
    ASSERT_NE(reopened, nullptr);
    EXPECT_THAT(read_visible(*reopened), ElementsAre(Pair(0U, ::testing::StartsWith("w1-0-")),
                                                     Pair(1U, ::testing::StartsWith("w1-1-")),
                                                     Pair(2U, ::testing::StartsWith("w2-0-")),
                                                     Pair(3U, ::testing::StartsWith("w2-1-"))));
}

// Regression test for a defect this campaign found (fixed by Hassan:
// recovery now syncs the active segment before exposing it). Delivery contract
// section 4: fsync records become visible only once durable, so "a consumer
// can never observe, and therefore never commit past, a record that a crash
// could take away". After a process crash, bytes that were written but never
// fdatasync'ed are still in the page cache; PartitionLog::recover() verifies
// them and sets the HWM to the log end without syncing, so they become visible
// although an OS crash or power loss could still take them away. Recovery
// should fdatasync the active segment before exposing its records (or expose
// only what it has synced).
TEST_F(PartitionLogFaultTest, RestartExposesUnsyncedFsyncRecordsOnlyAfterSyncingThem) {
    {
        auto log = open_faulty();
        ASSERT_TRUE(append(*log, "acked").ok());
        ASSERT_TRUE(sync(*log).ok());
        ASSERT_TRUE(append(*log, "never-synced").ok());
        // The process dies here: no sync, no clean shutdown.
    }
    FaultInjectionFileSystem restarted(real_);
    std::uint64_t active_syncs = 0;
    for (const FsOp op : {FsOp::sync_data, FsOp::sync}) {
        restarted.add_rule({.op = op, .path_matches = [&](const fs::path& p) {
                                active_syncs += p.filename() == segment_file_name(0) ? 1U : 0U;
                                return false;
                            }});
    }
    storage::PartitionRecovery recovery;
    auto log = PartitionLog::open(restarted, dir_.path(), config_, clock_, recovery).value();
    ASSERT_EQ(log->state(), PartitionState::healthy);
    if (log->offsets().high_watermark > 2) {
        EXPECT_GE(active_syncs, 1U)
            << "records 2-3 were never synced, yet recovery exposed them (HWM "
            << log->offsets().high_watermark << ") without an fdatasync of the segment";
    }
}

}  // namespace
}  // namespace rivet::test
