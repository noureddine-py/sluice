// Recovering the active segment from its recovery checkpoint (ADR 0007):
// startup scans only what the checkpoint does not cover, damage to records
// the checkpoint records as durable fails the partition instead of being
// truncated, and a checkpoint that cannot be trusted is ignored.

#include <filesystem>
#include <fstream>
#include <numeric>
#include <span>

#include <gtest/gtest.h>

#include "record/batch_builder.hpp"
#include "storage/partition_log.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/segment.hpp"
#include "support/batches.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using test::offsets_in;

void flip(const fs::path& file, std::uint64_t position) {
    std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
    f.seekg(static_cast<std::streamoff>(position));
    char c = 0;
    f.get(c);
    f.seekp(static_cast<std::streamoff>(position));
    f.put(static_cast<char>(c ^ 0x21));
}

class CheckpointRecoveryTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir dir_;
    test::ManualClock clock_;
    // Large segments: every batch stays in the active segment.
    PartitionConfig config_{.segment_bytes = 1U << 20U, .index_interval_bytes = 512};

    std::unique_ptr<PartitionLog> open(PartitionRecovery* recovery = nullptr,
                                       const fs::path& dir = {}) {
        PartitionRecovery local;
        auto log = PartitionLog::open(fs_, dir.empty() ? dir_.path() : dir, config_, clock_,
                                      recovery != nullptr ? *recovery : local);
        EXPECT_TRUE(log.ok()) << log.error().to_string();
        return std::move(log).value();
    }

    // Appends `n` batches of 2 records, then syncs.
    void append(PartitionLog& log, int n) {
        for (int i = 0; i < n; ++i) {
            Bytes batch = test::make_numbered_batch(0, 2, "v", 1'000 + i);
            ASSERT_TRUE(log.append(batch, test::header_of(batch)).ok());
        }
        ASSERT_TRUE(log.sync().ok());
    }

    fs::path active_file() const { return dir_.path() / segment_file_name(0); }
    fs::path checkpoint_file() const { return dir_.path() / checkpoint_file_name(0); }

    std::vector<std::uint64_t> read_all(const PartitionLog& log) {
        std::vector<std::uint64_t> out;
        for (std::uint64_t at = log.offsets().log_start_offset;;) {
            const auto r = log.read(at, 4096);
            EXPECT_TRUE(r.ok()) << r.error().to_string();
            if (!r.ok() || r->data.empty()) {
                break;
            }
            for (const std::uint64_t o : offsets_in(r->data)) {
                if (o >= at) {
                    out.push_back(o);
                }
            }
            at = r->next_offset;
        }
        return out;
    }

    // Positions and lengths of the batches in the active segment.
    std::vector<std::pair<std::uint64_t, std::uint64_t>> batches() const {
        std::ifstream in(active_file(), std::ios::binary);
        std::vector<char> raw((std::istreambuf_iterator<char>(in)),
                              std::istreambuf_iterator<char>());
        std::vector<std::pair<std::uint64_t, std::uint64_t>> out;
        for (std::uint64_t pos = kSegmentHeaderSize;
             pos + record::kBatchHeaderSize <= raw.size();) {
            const auto header = record::decode_batch_header(
                std::as_bytes(std::span(raw)).subspan(pos, record::kBatchHeaderSize),
                kScanBatchLimit, ErrorCode::corrupt_data);
            if (!header.ok() || pos + header->batch_length > raw.size()) {
                break;
            }
            out.emplace_back(pos, header->batch_length);
            pos += header->batch_length;
        }
        return out;
    }
};

TEST_F(CheckpointRecoveryTest, ACheckpointAtTheEndLeavesAlmostNothingToScan) {
    std::uint64_t file_size = 0;
    {
        auto log = open();
        append(*log, 300);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
        file_size = fs::file_size(active_file());
    }
    PartitionRecovery full;
    {
        // The same directory without its checkpoint, for comparison.
        const fs::path copy = dir_.path().parent_path() / (dir_.path().filename().string() + "-c");
        fs::copy(dir_.path(), copy);
        fs::remove(copy / checkpoint_file_name(0));
        auto log = open(&full, copy);
        EXPECT_FALSE(full.checkpoint_used);
        fs::remove_all(copy);
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_TRUE(rec.checkpoint_used);
    EXPECT_EQ(full.active_scanned_bytes, file_size - kSegmentHeaderSize);
    EXPECT_LE(rec.active_scanned_bytes, 512U + 200U) << "at most one index interval and a batch";
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 600, 600}));
    std::vector<std::uint64_t> all(600);
    std::iota(all.begin(), all.end(), 0U);
    EXPECT_EQ(read_all(*log), all);
    // Lookups through the resumed index: batch i holds timestamps 1000 + i
    // and 1001 + i, so 1150 is first reached by the second record of batch 149.
    EXPECT_EQ(log->offset_for_timestamp(1'150).value(), std::optional<std::uint64_t>(299));
}

TEST_F(CheckpointRecoveryTest, RecordsAfterTheCheckpointAreScannedAndKept) {
    {
        auto log = open();
        append(*log, 100);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
        append(*log, 50);  // durable, but after the checkpoint
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_TRUE(rec.checkpoint_used);
    EXPECT_EQ(log->offsets().high_watermark, 300U);
    EXPECT_EQ(read_all(*log).size(), 300U);
    const auto b = batches();
    const std::uint64_t tail_bytes = b.back().first + b.back().second - b[100].first;
    EXPECT_GE(rec.active_scanned_bytes, tail_bytes);
    EXPECT_LE(rec.active_scanned_bytes, tail_bytes + 512U + 200U);
}

TEST_F(CheckpointRecoveryTest, ATornTailAfterTheCheckpointIsStillTruncated) {
    {
        auto log = open();
        append(*log, 100);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
        append(*log, 10);
    }
    const auto b = batches();
    fs::resize_file(active_file(), b.back().first + 7);
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_GT(rec.truncated_bytes, 0U);
    EXPECT_EQ(log->offsets().high_watermark, 218U);
}

TEST_F(CheckpointRecoveryTest, DamageToDurableRecordsFailsInsteadOfBeingTruncated) {
    {
        auto log = open();
        append(*log, 100);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
    }
    // Damage the last batch, which the checkpoint records as durable. With
    // nothing valid after it, a scan alone would call this a torn tail.
    const auto b = batches();
    flip(active_file(), b.back().first + b.back().second - 3);
    {
        const fs::path copy = dir_.path().parent_path() / (dir_.path().filename().string() + "-c");
        fs::copy(dir_.path(), copy);
        fs::remove(copy / checkpoint_file_name(0));
        PartitionRecovery without;
        auto log = open(&without, copy);
        EXPECT_EQ(log->state(), PartitionState::healthy) << "without a checkpoint: torn tail";
        EXPECT_GT(without.truncated_bytes, 0U);
        fs::remove_all(copy);
    }
    auto log = open();
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_NE(log->failure_reason().find("records as durable"), std::string::npos)
        << log->failure_reason();
    EXPECT_EQ(fs::file_size(active_file()), b.back().first + b.back().second) << "nothing cut";
}

TEST_F(CheckpointRecoveryTest, ASegmentShorterThanItsDurablePrefixFails) {
    {
        auto log = open();
        append(*log, 100);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
    }
    fs::resize_file(active_file(), batches()[50].first);
    auto log = open();
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_NE(log->failure_reason().find("shorter than"), std::string::npos)
        << log->failure_reason();
}

TEST_F(CheckpointRecoveryTest, ADamagedCheckpointIsIgnoredAndRemoved) {
    {
        auto log = open();
        append(*log, 100);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
    }
    flip(checkpoint_file(), 20);
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_FALSE(rec.checkpoint_used);
    EXPECT_FALSE(fs::exists(checkpoint_file()));
    ASSERT_FALSE(rec.notes.empty());
    EXPECT_NE(rec.notes.front().find("ignored recovery checkpoint"), std::string::npos)
        << rec.notes.front();
    EXPECT_EQ(log->offsets().high_watermark, 200U);
}

TEST_F(CheckpointRecoveryTest, CheckpointsOfSealedSegmentsAreRemoved) {
    config_.segment_bytes = 2048;
    {
        auto log = open();
        append(*log, 5);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
        ASSERT_TRUE(fs::exists(checkpoint_file()));
        append(*log, 60);  // rolls: the old checkpoint goes with the roll
        ASSERT_GT(log->segment_count(), 1U);
        EXPECT_FALSE(fs::exists(checkpoint_file()));
    }
    // One left behind (as by a crash between rolling and removing it) is
    // removed at startup.
    std::ofstream(checkpoint_file()) << "stale";
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_FALSE(fs::exists(checkpoint_file()));
}

TEST_F(CheckpointRecoveryTest, ProducerStateComesFromTheCheckpointAndTheTail) {
    std::vector<ProducerBatch> recorded;
    {
        auto log = open();
        for (std::uint32_t i = 0; i < 40; ++i) {
            record::BatchBuilder builder{record::BatchLimits{}};
            ASSERT_TRUE(
                builder.add({.value = as_bytes(std::string_view("p")), .timestamp_ms = 1}).ok());
            const record::ProducerInfo producer{
                .producer_id = 42, .producer_epoch = 3, .base_sequence = i};
            Bytes batch = builder.finish(0, producer);
            const auto r = log->append(batch, test::header_of(batch));
            ASSERT_TRUE(r.ok());
            recorded.push_back(
                {.producer = producer, .base_offset = r->base_offset, .record_count = 1});
            if (i == 29) {
                ASSERT_TRUE(log->sync().ok());
                // The window a producer table would hold: its last five.
                ASSERT_TRUE(log->write_checkpoint(std::span(recorded).subspan(25)).ok());
            }
        }
        ASSERT_TRUE(log->sync().ok());
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_TRUE(rec.checkpoint_used);
    // The five checkpointed batches, then the ten scanned after it.
    const std::vector<ProducerBatch> expected(recorded.begin() + 25, recorded.end());
    EXPECT_EQ(rec.producer_batches, expected);
}

// Found by Noureddine Mermoune's crash-recovery benchmark: an os_buffered partition
// recovered after a crash never marked its recovered tail unsynced, so the
// tail was not synced, the durable extent did not grow and no checkpoint
// covered it until the next append; a second crash rescanned all of it.
TEST_F(CheckpointRecoveryTest, ARecoveredOsBufferedTailIsSyncedAndCheckpointedBeforeTheNextCrash) {
    config_.durability = Durability::os_buffered;
    {
        auto log = open();
        append(*log, 100);
        ASSERT_TRUE(log->write_checkpoint({}).ok());
        append(*log, 50);  // after the checkpoint
    }  // a crash: nothing closed
    const std::uint64_t size = fs::file_size(active_file());
    {
        PartitionRecovery rec;
        auto log = open(&rec);
        ASSERT_TRUE(rec.checkpoint_used);
        EXPECT_LT(log->durable_extent().position, size) << "only the checkpoint is known durable";
        EXPECT_TRUE(log->has_unsynced_data()) << "the recovered tail awaits a sync";
        ASSERT_TRUE(log->sync().ok());
        EXPECT_EQ(log->durable_extent().position, size);
        EXPECT_EQ(log->durable_extent().next_offset, 300U);
        EXPECT_FALSE(log->has_unsynced_data());
        ASSERT_TRUE(log->write_checkpoint({}).ok());
    }  // a second crash
    PartitionRecovery rec;
    auto log = open(&rec);
    EXPECT_TRUE(rec.checkpoint_used);
    const auto b = batches();
    EXPECT_LE(rec.active_scanned_bytes, b.back().second + 512U)
        << "the second recovery resumes at the end: at most the last batch or one index interval";
    EXPECT_EQ(read_all(*log).size(), 300U);
}

TEST_F(CheckpointRecoveryTest, AnOsBufferedTailWithoutACheckpointAwaitsItsSync) {
    config_.durability = Durability::os_buffered;
    {
        auto log = open();
        append(*log, 10);
    }
    auto log = open();
    EXPECT_EQ(log->durable_extent().position, kSegmentHeaderSize);
    EXPECT_TRUE(log->has_unsynced_data());
    ASSERT_TRUE(log->sync().ok());
    EXPECT_EQ(log->durable_extent().position, fs::file_size(active_file()));
    // An empty recovered partition has nothing to sync.
    test::TempDir empty;
    { auto fresh = open(nullptr, empty.path()); }
    auto reopened = open(nullptr, empty.path());
    EXPECT_FALSE(reopened->has_unsynced_data());
}

TEST_F(CheckpointRecoveryTest, OnlySyncedBytesAreDurable) {
    config_.durability = Durability::os_buffered;
    auto log = open();
    Bytes batch = test::make_numbered_batch(0, 2);
    ASSERT_TRUE(log->append(batch, test::header_of(batch)).ok());
    EXPECT_EQ(log->durable_extent(),
              (DurableExtent{.segment_base = 0, .position = kSegmentHeaderSize, .next_offset = 0}))
        << "visible in os_buffered mode, but not yet durable";
    ASSERT_TRUE(log->sync().ok());
    EXPECT_EQ(log->durable_extent().next_offset, 2U);
    EXPECT_EQ(log->durable_extent().position, fs::file_size(active_file()));
}

}  // namespace
}  // namespace rivet::storage
