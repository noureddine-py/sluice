#include "recovery/partition_workload.hpp"

#include <format>
#include <random>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "support/batches.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {

namespace fs = std::filesystem;
using storage::PartitionState;

void AcknowledgementModel::before_append(std::uint64_t base,
                                         const std::vector<std::string>& values) {
    for (std::size_t i = 0; i < values.size(); ++i) {
        candidates_[base + i].insert(values[i]);
    }
}

void AcknowledgementModel::after_append(const Result<storage::AppendResult>& result,
                                        const storage::PartitionLog& log, std::uint64_t base,
                                        const std::vector<std::string>& values,
                                        const storage::PartitionOffsets& before) {
    const storage::PartitionOffsets now = log.offsets();
    EXPECT_GE(now.high_watermark, before.high_watermark) << "the HWM never moves back";
    EXPECT_LE(now.high_watermark, now.log_end_offset);
    if (result.ok()) {
        EXPECT_EQ(result->base_offset, base);
        EXPECT_EQ(result->record_count, values.size());
        for (std::size_t i = 0; i < values.size(); ++i) {
            appended_[base + i] = values[i];
        }
        appended_end_ = base + values.size();
        EXPECT_EQ(now.log_end_offset, appended_end_);
        if (durability_ == storage::Durability::os_buffered) {
            EXPECT_TRUE(result->visible);
            EXPECT_EQ(now.high_watermark, appended_end_);
            acknowledged_end_ = appended_end_;
        } else {
            EXPECT_FALSE(result->visible) << "fsync records are visible only after a sync";
        }
        return;
    }
    switch (result.code()) {
        case ErrorCode::no_space:
        case ErrorCode::io_error:
            // A clean failure: the write was undone and only this batch failed.
            EXPECT_EQ(log.state(), PartitionState::healthy) << result.error().to_string();
            EXPECT_EQ(now.log_end_offset, before.log_end_offset);
            break;
        case ErrorCode::storage_failure:
        case ErrorCode::partition_unavailable:
            EXPECT_EQ(log.state(), PartitionState::failed) << result.error().to_string();
            break;
        default:
            ADD_FAILURE() << "unexpected append error " << result.error().to_string();
    }
}

void AcknowledgementModel::after_sync(const Status& status, const storage::PartitionLog& log,
                                      const storage::PartitionOffsets& before) {
    const storage::PartitionOffsets now = log.offsets();
    if (status.ok()) {
        EXPECT_EQ(log.state(), PartitionState::healthy);
        EXPECT_EQ(now.log_end_offset, appended_end_);
        EXPECT_EQ(now.high_watermark, appended_end_) << "a successful sync exposes every append";
        acknowledged_end_ = appended_end_;
        return;
    }
    EXPECT_TRUE(status.code() == ErrorCode::storage_failure
                || status.code() == ErrorCode::partition_unavailable)
        << status.error().to_string();
    EXPECT_EQ(log.state(), PartitionState::failed) << "a failed sync fails the partition";
    EXPECT_EQ(now.high_watermark, before.high_watermark) << "a failed sync exposes nothing";
    EXPECT_EQ(log.read(now.log_start_offset, 1024).code(), ErrorCode::partition_unavailable);
}

void AcknowledgementModel::after_retention(const storage::PartitionLog& log) {
    kept_from_ = std::max(kept_from_, log.offsets().log_start_offset);
}

void AcknowledgementModel::verify_recovered(const storage::PartitionLog& log) const {
    ASSERT_EQ(log.state(), PartitionState::healthy)
        << "recovery after a crash must succeed: " << log.failure_reason();
    const storage::PartitionOffsets offsets = log.offsets();
    EXPECT_EQ(offsets.high_watermark, offsets.log_end_offset)
        << "everything recovery kept is visible";
    EXPECT_LE(offsets.log_start_offset, kept_from_) << "records retention kept were lost";
    EXPECT_GE(offsets.log_end_offset, acknowledged_end_) << "acknowledged records were lost";

    const auto records = read_visible(log);
    std::uint64_t expected = offsets.log_start_offset;
    std::map<std::uint64_t, std::string> present;
    for (const auto& [offset, value] : records) {
        EXPECT_EQ(offset, expected) << "offsets are contiguous";
        expected = offset + 1;
        const auto it = candidates_.find(offset);
        EXPECT_TRUE(it != candidates_.end() && it->second.contains(value))
            << "offset " << offset << " holds '" << value << "', which was never appended there";
        present.emplace(offset, value);
    }
    EXPECT_EQ(expected, offsets.log_end_offset);
    for (std::uint64_t o = std::max(kept_from_, offsets.log_start_offset); o < acknowledged_end_;
         ++o) {
        const auto it = present.find(o);
        if (it == present.end()) {
            ADD_FAILURE() << "acknowledged offset " << o << " is missing";
            continue;
        }
        EXPECT_EQ(it->second, appended_.at(o)) << "acknowledged offset " << o << " changed";
    }
}

storage::PartitionConfig PartitionWorkload::config() const {
    return storage::PartitionConfig{.segment_bytes = 1024,
                                    .segment_ms = 1000,
                                    .index_interval_bytes = 256,
                                    .durability = durability};
}

void run_partition_workload(io::FileSystem& fs, const fs::path& dir,
                            const PartitionWorkload& workload, AcknowledgementModel& model) {
    using namespace std::chrono_literals;
    ManualClock clock;
    storage::PartitionRecovery recovery;
    auto opened = storage::PartitionLog::open(fs, dir, workload.config(), clock, recovery);
    ASSERT_TRUE(opened.ok()) << opened.error().to_string();
    storage::PartitionLog& log = **opened;

    // mt19937_64's output sequence is fixed by the standard, so a seed means
    // the same workload with every compiler and standard library.
    std::mt19937_64 rng(workload.seed);
    std::uint64_t attempt = 0;
    for (std::size_t step = 0; step < workload.steps; ++step) {
        const std::uint64_t pick = rng() % 100;
        const storage::PartitionOffsets before = log.offsets();
        if (pick < 55) {
            std::vector<std::string> values;
            const std::uint64_t count = 1 + rng() % 3;
            for (std::uint64_t i = 0; i < count; ++i) {
                values.push_back(std::format("s{}-a{}-{}-", workload.seed, attempt, i)
                                 + std::string(rng() % 120, 'x'));
            }
            ++attempt;
            Bytes batch = make_batch(0, values, clock.wall_time_ms());
            model.before_append(before.log_end_offset, values);
            const Result<storage::AppendResult> appended = log.append(batch, header_of(batch));
            model.after_append(appended, log, before.log_end_offset, values, before);
        } else if (pick < 80) {
            const Status synced = log.sync();
            model.after_sync(synced, log, before);
        } else if (pick < 90) {
            clock.advance(600ms);
            if (const Status rolled = log.roll_if_due(); !rolled.ok()) {
                EXPECT_EQ(log.state(), PartitionState::failed) << rolled.error().to_string();
            }
        } else {
            const auto retained = log.apply_retention({.retention_bytes = 1500});
            if (!retained.ok()) {
                EXPECT_EQ(log.state(), PartitionState::failed) << retained.error().to_string();
            }
            model.after_retention(log);
        }
    }
    const storage::PartitionOffsets before = log.offsets();
    const Status synced = log.sync();
    model.after_sync(synced, log, before);
}

std::unique_ptr<storage::PartitionLog> reopen_partition(const fs::path& dir,
                                                        const storage::PartitionConfig& config,
                                                        const Clock& clock,
                                                        storage::PartitionRecovery* recovery) {
    storage::PartitionRecovery local;
    auto log = storage::PartitionLog::open(io::posix_file_system(), dir, config, clock,
                                           recovery != nullptr ? *recovery : local);
    EXPECT_TRUE(log.ok()) << log.error().to_string();
    return log.ok() ? std::move(log).value() : nullptr;
}

std::vector<std::pair<std::uint64_t, std::string>> read_visible(const storage::PartitionLog& log) {
    std::vector<std::pair<std::uint64_t, std::string>> out;
    for (std::uint64_t at = log.offsets().log_start_offset;;) {
        const auto fetched = log.read(at, 64U << 10U);
        if (!fetched.ok()) {
            ADD_FAILURE() << "read at " << at << ": " << fetched.error().to_string();
            break;
        }
        if (fetched->data.empty()) {
            break;
        }
        const auto offsets = offsets_in(fetched->data);
        const auto values = values_in(fetched->data);
        for (std::size_t i = 0; i < offsets.size(); ++i) {
            if (offsets[i] >= at) {
                out.emplace_back(offsets[i], values[i]);
            }
        }
        at = fetched->next_offset;
    }
    return out;
}

std::vector<std::string> leftover_files(const fs::path& dir) {
    std::vector<std::string> out;
    for (const std::string& name : io::posix_file_system().list_directory(dir).value()) {
        if (name.ends_with(".deleted") || name.ends_with(".tmp")) {
            out.push_back(name);
        }
    }
    return out;
}

namespace {

// Restarts `dir` on the real file system and checks it against `model`.
void verify_restart(const fs::path& dir, const PartitionWorkload& workload,
                    const AcknowledgementModel& model) {
    ManualClock clock;
    auto log = reopen_partition(dir, workload.config(), clock);
    ASSERT_NE(log, nullptr);
    model.verify_recovered(*log);
    EXPECT_THAT(leftover_files(dir), ::testing::IsEmpty())
        << "recovery leaves no .deleted or .tmp files";
}

}  // namespace

SweepStats clean_run(const PartitionWorkload& workload) {
    TempDir dir("rivet-recovery");
    FaultInjectionFileSystem counter(io::posix_file_system());
    SweepStats stats;
    // Never-matching rules that only observe calls. Every segment is created
    // by opening a new *.log and removed by unlinking its *.deleted rename.
    counter.add_rule({.op = FsOp::open, .path_matches = [&](const fs::path& p) {
                          stats.segments_created += p.extension() == ".log" ? 1U : 0U;
                          return false;
                      }});
    counter.add_rule({.op = FsOp::remove_file, .path_matches = [&](const fs::path& p) {
                          stats.segments_removed += p.extension() == ".deleted" ? 1U : 0U;
                          return false;
                      }});
    AcknowledgementModel model(workload.durability);
    run_partition_workload(counter, dir.path(), workload, model);
    EXPECT_GT(model.acknowledged_end(), 0U) << "the workload acknowledges nothing";
    verify_restart(dir.path(), workload, model);
    stats.mutations = counter.mutating_count();
    stats.writes = counter.count(FsOp::write_at);
    return stats;
}

SweepStats sweep_crash_after_every_mutation(const PartitionWorkload& workload) {
    SweepStats stats = clean_run(workload);
    if (::testing::Test::HasFailure()) {
        return stats;
    }
    for (std::uint64_t n = 0; n <= stats.mutations; ++n) {
        SCOPED_TRACE(std::format("seed {}: crash after {} of {} mutations", workload.seed, n,
                                 stats.mutations));
        TempDir dir("rivet-recovery");
        FaultInjectionFileSystem faulty(io::posix_file_system());
        faulty.crash_after(n);
        AcknowledgementModel model(workload.durability);
        run_partition_workload(faulty, dir.path(), workload, model);
        EXPECT_EQ(faulty.crashed(), n < stats.mutations) << "the workload is deterministic";
        verify_restart(dir.path(), workload, model);
        ++stats.restarts;
        if (::testing::Test::HasFailure()) {
            break;
        }
    }
    return stats;
}

SweepStats sweep_torn_writes(const PartitionWorkload& workload) {
    SweepStats stats = clean_run(workload);
    if (::testing::Test::HasFailure()) {
        return stats;
    }
    for (std::uint64_t k = 1; k <= stats.writes; ++k) {
        for (const std::size_t torn : {std::size_t{37}, std::size_t{100}}) {
            SCOPED_TRACE(std::format("seed {}: write {} of {} torn after {} bytes", workload.seed,
                                     k, stats.writes, torn));
            TempDir dir("rivet-recovery");
            FaultInjectionFileSystem faulty(io::posix_file_system());
            const auto rule = faulty.add_rule(
                {.op = FsOp::write_at, .nth = k, .short_write = torn, .crash = true});
            AcknowledgementModel model(workload.durability);
            run_partition_workload(faulty, dir.path(), workload, model);
            EXPECT_EQ(faulty.times_fired(rule), 1U);
            verify_restart(dir.path(), workload, model);
            ++stats.restarts;
            if (::testing::Test::HasFailure()) {
                return stats;
            }
        }
    }
    return stats;
}

SweepStats sweep_crashes_during_recovery(const PartitionWorkload& workload) {
    SweepStats stats = clean_run(workload);
    if (::testing::Test::HasFailure()) {
        return stats;
    }
    io::FileSystem& real = io::posix_file_system();
    for (std::uint64_t n = 0; n <= stats.mutations; ++n) {
        TempDir crashed("rivet-recovery");
        AcknowledgementModel model(workload.durability);
        {
            FaultInjectionFileSystem first(real);
            first.crash_after(n);
            run_partition_workload(first, crashed.path(), workload, model);
        }
        // How many mutations does recovering this state take?
        std::uint64_t recovery_mutations = 0;
        {
            TempDir probe("rivet-recovery");
            fs::copy(crashed.path(), probe.path(), fs::copy_options::recursive);
            FaultInjectionFileSystem counter(real);
            ManualClock clock;
            storage::PartitionRecovery recovery;
            EXPECT_TRUE(storage::PartitionLog::open(counter, probe.path(), workload.config(), clock,
                                                    recovery)
                            .ok());
            recovery_mutations = counter.mutating_count();
        }
        for (std::uint64_t m = 0; m < recovery_mutations; ++m) {
            SCOPED_TRACE(
                std::format("seed {}: crash after {} mutations, then after {} of {} "
                            "recovery mutations",
                            workload.seed, n, m, recovery_mutations));
            TempDir run("rivet-recovery");
            fs::copy(crashed.path(), run.path(), fs::copy_options::recursive);
            {
                FaultInjectionFileSystem second(real);
                second.crash_after(m);
                ManualClock clock;
                storage::PartitionRecovery recovery;
                EXPECT_TRUE(storage::PartitionLog::open(second, run.path(), workload.config(),
                                                        clock, recovery)
                                .ok());
                EXPECT_TRUE(second.crashed());
            }
            verify_restart(run.path(), workload, model);
            ++stats.restarts;
            if (::testing::Test::HasFailure()) {
                return stats;
            }
        }
    }
    return stats;
}

}  // namespace rivet::test
