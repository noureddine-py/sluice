// Acceptance scenario 14: retention and concurrent readers interact safely.
//
// A writer thread appends, syncs and applies aggressive size-based retention
// in a loop while reader threads fetch from random offsets. Every record a
// reader receives must carry the value written at its offset (values encode
// their offset), batches must be whole, and the only acceptable error is
// offset_out_of_range for an offset retention has already removed.

#include <atomic>
#include <random>
#include <thread>

#include <gtest/gtest.h>

#include "storage/partition_log.hpp"
#include "support/batches.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage {
namespace {

TEST(RetentionConcurrency, ReadersNeverSeePartialOrForeignDataWhileSegmentsAreRemoved) {
    test::TempDir dir;
    test::ManualClock clock;
    const PartitionConfig config{.segment_bytes = 4096, .index_interval_bytes = 512};
    PartitionRecovery rec;
    auto log = PartitionLog::open(io::posix_file_system(), dir.path(), config, clock, rec).value();

    constexpr int kBatches = 1500;
    constexpr std::uint32_t kPerBatch = 8;
    std::atomic<bool> writing{true};
    std::atomic<std::uint64_t> retention_passes{0};
    std::atomic<std::uint64_t> reads_ok{0};
    std::atomic<std::uint64_t> reads_trimmed{0};
    std::atomic<bool> bad{false};

    std::thread writer([&] {
        for (int i = 0; i < kBatches; ++i) {
            // Each record's value is "v-<offset>", because make_numbered_batch
            // numbers from the base offset the partition will assign.
            const std::uint64_t base = log->offsets().log_end_offset;
            Bytes batch = test::make_numbered_batch(base, kPerBatch, "v");
            if (!log->append(batch, test::header_of(batch)).ok() || !log->sync().ok()) {
                bad = true;
                break;
            }
            if (i % 10 == 0) {
                if (!log->apply_retention(RetentionPolicy{.retention_bytes = 8192}).ok()) {
                    bad = true;
                    break;
                }
                ++retention_passes;
            }
        }
        writing = false;
    });

    std::vector<std::thread> readers;
    const unsigned seed = 20261115;
    for (int r = 0; r < 4; ++r) {
        readers.emplace_back([&, r] {
            std::mt19937_64 rng(seed + static_cast<unsigned>(r));
            while (writing.load() && !bad.load()) {
                const PartitionOffsets o = log->offsets();
                if (o.high_watermark <= o.log_start_offset) {
                    continue;
                }
                const std::uint64_t at =
                    o.log_start_offset + rng() % (o.high_watermark - o.log_start_offset);
                const auto fetched = log->read(at, 2048);
                if (!fetched.ok()) {
                    if (fetched.code() == ErrorCode::offset_out_of_range) {
                        ++reads_trimmed;  // retention moved the start past `at`
                        continue;
                    }
                    ADD_FAILURE() << "unexpected read error: " << fetched.error().to_string();
                    bad = true;
                    return;
                }
                const auto offsets = test::offsets_in(fetched->data);
                const auto values = test::values_in(fetched->data);
                if (offsets.empty() || offsets.front() > at) {
                    ADD_FAILURE() << "read at " << at << " did not start with its batch";
                    bad = true;
                    return;
                }
                for (std::size_t i = 0; i < offsets.size(); ++i) {
                    if (values[i] != "v-" + std::to_string(offsets[i])
                        || (i > 0 && offsets[i] != offsets[i - 1] + 1)) {
                        ADD_FAILURE() << "offset " << offsets[i] << " holds " << values[i];
                        bad = true;
                        return;
                    }
                }
                ++reads_ok;
            }
        });
    }
    writer.join();
    for (auto& t : readers) {
        t.join();
    }
    EXPECT_FALSE(bad.load()) << "seed " << seed;
    EXPECT_EQ(log->state(), PartitionState::healthy);
    EXPECT_GT(retention_passes.load(), 100U);
    EXPECT_GT(log->offsets().log_start_offset, 0U) << "retention actually removed segments";
    EXPECT_GT(reads_ok.load(), 0U);
    RecordProperty("reads_ok", std::to_string(reads_ok.load()));
    RecordProperty("reads_trimmed", std::to_string(reads_trimmed.load()));
}

}  // namespace
}  // namespace rivet::storage
