// Crash campaigns over a partition log: the same deterministic workload is
// run once per crash point, the "process" dies there, and a fresh PartitionLog
// on the real file system must recover every acknowledged record
// (recovery/partition_workload.hpp states the invariant).

#include <format>
#include <ostream>

#include <gtest/gtest.h>

#include "recovery/partition_workload.hpp"

namespace rivet::test {
namespace {

using storage::Durability;

struct SweepCase {
    std::uint64_t seed;
    Durability durability;
};

void PrintTo(const SweepCase& c, std::ostream* os) {
    *os << "seed " << c.seed << (c.durability == Durability::fsync ? " fsync" : " os_buffered");
}

std::string case_name(const ::testing::TestParamInfo<SweepCase>& info) {
    return std::format("seed{}_{}", info.param.seed,
                       info.param.durability == Durability::fsync ? "fsync" : "os_buffered");
}

class PartitionCrashSweep : public ::testing::TestWithParam<SweepCase> {
  protected:
    PartitionWorkload workload_{.seed = GetParam().seed, .durability = GetParam().durability};

    // The sweeps are only meaningful if the workload rolls segments and
    // applies retention, not just appends to one file.
    void record(const SweepStats& stats) {
        RecordProperty("mutations", std::to_string(stats.mutations));
        RecordProperty("segments_created", std::to_string(stats.segments_created));
        RecordProperty("segments_removed", std::to_string(stats.segments_removed));
        RecordProperty("restarts", std::to_string(stats.restarts));
        EXPECT_GT(stats.mutations, 50U);
        EXPECT_GE(stats.segments_created, 4U);
        EXPECT_GE(stats.segments_removed, 1U);
        EXPECT_GT(stats.restarts, 0U);
    }
};

TEST_P(PartitionCrashSweep, AcknowledgedRecordsSurviveACrashAfterEveryMutation) {
    record(sweep_crash_after_every_mutation(workload_));
}

// Covers segment headers and index files as well as batches.
TEST_P(PartitionCrashSweep, TornWriteAtEveryWriteIsRecovered) {
    record(sweep_torn_writes(workload_));
}

// Recovery itself writes (truncating a torn tail, rewriting an interrupted
// segment header, removing leftovers, creating segment 0, rewriting an
// index); a second crash in the middle of that must not lose anything either.
TEST_P(PartitionCrashSweep, RecoveryInterruptedByASecondCrashStillRecovers) {
    record(sweep_crashes_during_recovery(workload_));
}

INSTANTIATE_TEST_SUITE_P(Workloads, PartitionCrashSweep,
                         ::testing::Values(SweepCase{1, Durability::fsync},
                                           SweepCase{2, Durability::fsync},
                                           SweepCase{3, Durability::os_buffered}),
                         case_name);

}  // namespace
}  // namespace rivet::test
