// Crash campaign over recovery checkpoints (ADR 0007). A workload appends,
// syncs and writes checkpoints; a crash is simulated before each of its
// mutations in turn. After every crash the partition must recover healthy
// (an interrupted checkpoint write is never mistaken for damage), keep
// every record that a sync acknowledged, and use a checkpoint whenever a
// complete one was written.

#include <format>

#include <gtest/gtest.h>

#include "storage/partition_log.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "support/batches.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage {
namespace {

using test::FaultInjectionFileSystem;

struct Outcome {
    std::uint64_t acknowledged = 0;  // records covered by a successful sync
    bool checkpoint_written = false;
};

// 60 batches of 3 records; a sync after every 4th, a checkpoint after every
// 3rd sync. Stops at the first failure, as a crashed process would.
Outcome workload(io::FileSystem& fs, const std::filesystem::path& dir, const Clock& clock,
                 const PartitionConfig& config) {
    Outcome out;
    PartitionRecovery rec;
    auto log = PartitionLog::open(fs, dir, config, clock, rec);
    if (!log.ok() || (*log)->state() != PartitionState::healthy) {
        return out;
    }
    std::uint64_t appended = 0;
    for (int i = 0; i < 60; ++i) {
        Bytes batch = test::make_numbered_batch(0, 3, "c", 1'000 + i);
        if (!(*log)->append(batch, test::header_of(batch)).ok()) {
            return out;
        }
        appended += 3;
        if (i % 4 == 3) {
            if (!(*log)->sync().ok()) {
                return out;
            }
            out.acknowledged = appended;
            if (i % 12 == 11) {
                if (!(*log)->write_checkpoint({}).ok()) {
                    return out;
                }
                out.checkpoint_written = true;
            }
        }
    }
    return out;
}

TEST(CheckpointCrashTest, EveryInterruptionRecoversWithEveryAcknowledgedRecord) {
    io::FileSystem& real = io::posix_file_system();
    test::ManualClock clock;
    for (const Durability durability : {Durability::fsync, Durability::os_buffered}) {
        const PartitionConfig config{
            .segment_bytes = 4096, .index_interval_bytes = 256, .durability = durability};
        std::uint64_t total = 0;
        {
            test::TempDir probe("rivet-ckpt-crash");
            FaultInjectionFileSystem counter(real);
            const Outcome full = workload(counter, probe.path(), clock, config);
            ASSERT_EQ(full.acknowledged, 180U);
            ASSERT_TRUE(full.checkpoint_written);
            total = counter.mutating_count();
        }
        std::size_t recovered_from_checkpoint = 0;
        for (std::uint64_t n = 0; n < total; ++n) {
            SCOPED_TRACE(std::format("{}: crash after {} of {} mutations",
                                     durability == Durability::fsync ? "fsync" : "os_buffered", n,
                                     total));
            test::TempDir tmp("rivet-ckpt-crash");
            Outcome before;
            {
                FaultInjectionFileSystem faulty(real);
                faulty.crash_after(n);
                before = workload(faulty, tmp.path(), clock, config);
            }
            PartitionRecovery rec;
            auto log = PartitionLog::open(real, tmp.path(), config, clock, rec);
            ASSERT_TRUE(log.ok()) << log.error().to_string();
            ASSERT_EQ((*log)->state(), PartitionState::healthy) << (*log)->failure_reason();
            EXPECT_GE((*log)->offsets().high_watermark, before.acknowledged);
            EXPECT_EQ((*log)->offsets().high_watermark % 3, 0U) << "whole batches only";
            if (rec.checkpoint_used) {
                ++recovered_from_checkpoint;
            }
            // Reads cover every offset up to the high watermark.
            std::uint64_t expected = 0;
            for (std::uint64_t at = 0;;) {
                const auto r = (*log)->read(at, 1U << 16U);
                ASSERT_TRUE(r.ok()) << r.error().to_string();
                if (r->data.empty()) {
                    break;
                }
                for (const std::uint64_t o : test::offsets_in(r->data)) {
                    if (o >= at) {
                        ASSERT_EQ(o, expected);
                        ++expected;
                    }
                }
                at = r->next_offset;
            }
            EXPECT_EQ(expected, (*log)->offsets().high_watermark);
        }
        EXPECT_GT(recovered_from_checkpoint, 0U) << "some crash points follow a checkpoint";
    }
}

}  // namespace
}  // namespace rivet::storage
