// Crash campaigns over a partition log: the same deterministic workload is
// run once per crash point, the "process" dies there, and a fresh PartitionLog
// on the real file system must recover every acknowledged record
// (recovery/partition_workload.hpp states the invariant).

#include <format>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "recovery/partition_workload.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using storage::Durability;
using ::testing::IsEmpty;

struct SweepCase {
    std::uint64_t seed;
    Durability durability;
};

std::string case_name(const ::testing::TestParamInfo<SweepCase>& info) {
    return std::format("seed{}_{}", info.param.seed,
                       info.param.durability == Durability::fsync ? "fsync" : "os_buffered");
}

struct CleanRun {
    std::uint64_t mutations = 0;
    std::uint64_t writes = 0;
    std::uint64_t segments_created = 0;
    std::uint64_t segments_removed = 0;
};

class PartitionCrashSweep : public ::testing::TestWithParam<SweepCase> {
  protected:
    PartitionWorkload workload_{.seed = GetParam().seed, .durability = GetParam().durability};
    io::FileSystem& real_ = io::posix_file_system();

    // Runs the workload without faults to learn how many operations of each
    // kind it performs, and checks that the fault-free run satisfies the
    // model too (otherwise every crash point would fail for the same reason).
    CleanRun clean_run() {
        TempDir dir("rivet-recovery");
        FaultInjectionFileSystem counter(real_);
        std::uint64_t segments_created = 0;
        std::uint64_t segments_removed = 0;
        // Never-matching rules used only to observe calls.
        counter.add_rule({.op = FsOp::open, .path_matches = [&](const fs::path& p) {
                              segments_created += p.extension() == ".log" ? 1U : 0U;
                              return false;
                          }});
        counter.add_rule({.op = FsOp::remove_file, .path_matches = [&](const fs::path& p) {
                              segments_removed += p.extension() == ".deleted" ? 1U : 0U;
                              return false;
                          }});
        AcknowledgementModel model(workload_.durability);
        run_partition_workload(counter, dir.path(), workload_, model);
        EXPECT_GT(model.acknowledged_end(), 0U) << "the workload acknowledges nothing";
        ManualClock clock;
        auto log = reopen_partition(dir.path(), workload_.config(), clock);
        if (log != nullptr) {
            model.verify_recovered(*log);
        }
        // Every segment file is created with create_exclusive and removed by
        // renaming it to *.deleted, so these counts show the workload rolled
        // and applied retention rather than staying in one segment.
        const CleanRun run{.mutations = counter.mutating_count(),
                           .writes = counter.count(FsOp::write_at),
                           .segments_created = segments_created,
                           .segments_removed = segments_removed};
        RecordProperty("mutations", std::to_string(run.mutations));
        RecordProperty("segments_created", std::to_string(run.segments_created));
        RecordProperty("segments_removed", std::to_string(run.segments_removed));
        EXPECT_GE(run.segments_created, 4U);
        EXPECT_GE(run.segments_removed, 1U);
        return run;
    }

    // Reopens `dir` with the real file system and checks it against `model`.
    void verify_restart(const fs::path& dir, const AcknowledgementModel& model) {
        ManualClock clock;
        auto log = reopen_partition(dir, workload_.config(), clock);
        ASSERT_NE(log, nullptr);
        model.verify_recovered(*log);
        EXPECT_THAT(leftover_files(dir), IsEmpty()) << "recovery leaves no .deleted or .tmp files";
    }
};

TEST_P(PartitionCrashSweep, AcknowledgedRecordsSurviveACrashAfterEveryMutation) {
    const CleanRun clean = clean_run();
    ASSERT_FALSE(HasFailure());
    ASSERT_GT(clean.mutations, 50U) << "workload too small to exercise rolls and retention";

    for (std::uint64_t n = 0; n <= clean.mutations; ++n) {
        SCOPED_TRACE(std::format("seed {}: crash after {} of {} mutations", workload_.seed, n,
                                 clean.mutations));
        TempDir dir("rivet-recovery");
        FaultInjectionFileSystem faulty(real_);
        faulty.crash_after(n);
        AcknowledgementModel model(workload_.durability);
        run_partition_workload(faulty, dir.path(), workload_, model);
        EXPECT_EQ(faulty.crashed(), n < clean.mutations) << "the workload is deterministic";
        verify_restart(dir.path(), model);
        if (HasFailure()) {
            break;  // later crash points would repeat the same diagnosis
        }
    }
}

// A crash in the middle of a write: a prefix of the bytes reaches the file
// (a partial batch header, or a whole header with part of the payload), then
// the process dies. Covers segment headers and index files as well as batches.
TEST_P(PartitionCrashSweep, TornWriteAtEveryWriteIsRecovered) {
    const CleanRun clean = clean_run();
    ASSERT_FALSE(HasFailure());

    for (std::uint64_t k = 1; k <= clean.writes; ++k) {
        for (const std::size_t torn : {std::size_t{37}, std::size_t{100}}) {
            SCOPED_TRACE(std::format("seed {}: write {} of {} torn after {} bytes", workload_.seed,
                                     k, clean.writes, torn));
            TempDir dir("rivet-recovery");
            FaultInjectionFileSystem faulty(real_);
            const auto rule = faulty.add_rule(
                {.op = FsOp::write_at, .nth = k, .short_write = torn, .crash = true});
            AcknowledgementModel model(workload_.durability);
            run_partition_workload(faulty, dir.path(), workload_, model);
            EXPECT_EQ(faulty.times_fired(rule), 1U);
            verify_restart(dir.path(), model);
            if (HasFailure()) {
                return;
            }
        }
    }
}

// Recovery itself writes (truncating a torn tail, rewriting an interrupted
// segment header, removing leftovers, creating segment 0, rewriting an
// index). A second crash in the middle of that must not lose anything either.
TEST_P(PartitionCrashSweep, RecoveryInterruptedByASecondCrashStillRecovers) {
    const CleanRun clean = clean_run();
    ASSERT_FALSE(HasFailure());

    std::uint64_t recoveries_crashed = 0;
    for (std::uint64_t n = 0; n <= clean.mutations; ++n) {
        TempDir crashed("rivet-recovery");
        FaultInjectionFileSystem first(real_);
        first.crash_after(n);
        AcknowledgementModel model(workload_.durability);
        run_partition_workload(first, crashed.path(), workload_, model);

        // How many mutations does recovering this state take?
        std::uint64_t recovery_mutations = 0;
        {
            TempDir probe("rivet-recovery");
            fs::copy(crashed.path(), probe.path(), fs::copy_options::recursive);
            FaultInjectionFileSystem counter(real_);
            ManualClock clock;
            storage::PartitionRecovery rec;
            ASSERT_TRUE(
                storage::PartitionLog::open(counter, probe.path(), workload_.config(), clock, rec)
                    .ok());
            recovery_mutations = counter.mutating_count();
        }
        for (std::uint64_t m = 0; m < recovery_mutations; ++m) {
            SCOPED_TRACE(
                std::format("seed {}: crash after {} mutations, then after {} of {} "
                            "recovery mutations",
                            workload_.seed, n, m, recovery_mutations));
            TempDir run("rivet-recovery");
            fs::copy(crashed.path(), run.path(), fs::copy_options::recursive);
            {
                FaultInjectionFileSystem second(real_);
                second.crash_after(m);
                ManualClock clock;
                storage::PartitionRecovery rec;
                ASSERT_TRUE(
                    storage::PartitionLog::open(second, run.path(), workload_.config(), clock, rec)
                        .ok());
                EXPECT_TRUE(second.crashed());
            }
            ++recoveries_crashed;
            verify_restart(run.path(), model);
            if (HasFailure()) {
                return;
            }
        }
    }
    RecordProperty("recoveries_crashed", std::to_string(recoveries_crashed));
    EXPECT_GT(recoveries_crashed, 0U) << "no crash point left recovery any work";
}

INSTANTIATE_TEST_SUITE_P(Workloads, PartitionCrashSweep,
                         ::testing::Values(SweepCase{1, Durability::fsync},
                                           SweepCase{2, Durability::fsync},
                                           SweepCase{3, Durability::os_buffered}),
                         case_name);

}  // namespace
}  // namespace rivet::test
