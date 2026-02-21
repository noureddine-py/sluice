#include "storage/partition_log.hpp"

#include <numeric>

#include <gtest/gtest.h>

#include "support/batches.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage {
namespace {

using namespace std::chrono_literals;
using test::make_numbered_batch;
using test::offsets_in;
using test::values_in;

class PartitionLogTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir dir_;
    test::ManualClock clock_;
    PartitionConfig config_{.segment_bytes = 2048, .index_interval_bytes = 512};

    std::unique_ptr<PartitionLog> open(PartitionRecovery* recovery = nullptr) {
        PartitionRecovery local;
        auto log = PartitionLog::open(fs_, dir_.path(), config_, clock_,
                                      recovery != nullptr ? *recovery : local);
        EXPECT_TRUE(log.ok()) << log.error().to_string();
        return std::move(log).value();
    }

    // Appends one batch of `count` records and returns its base offset.
    std::uint64_t append(PartitionLog& log, std::uint32_t count, const std::string& prefix = "v") {
        Bytes batch = make_numbered_batch(0, count, prefix, clock_.wall_time_ms());
        const auto r = log.append(batch, test::header_of(batch));
        EXPECT_TRUE(r.ok()) << r.error().to_string();
        return r.ok() ? r->base_offset : 0;
    }

    // Reads every visible record from `from`, following next_offset.
    std::vector<std::uint64_t> read_all(const PartitionLog& log, std::uint64_t from) {
        std::vector<std::uint64_t> out;
        for (std::uint64_t at = from;;) {
            const auto r = log.read(at, 700);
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
};

TEST_F(PartitionLogTest, NewPartitionStartsEmpty) {
    PartitionRecovery rec;
    auto log = open(&rec);
    EXPECT_TRUE(rec.created);
    EXPECT_EQ(rec.segments, 1U);
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 0, 0}));
    EXPECT_EQ(log->state(), PartitionState::healthy);
    const auto r = log->read(0, 100);
    ASSERT_TRUE(r.ok());
    EXPECT_TRUE(r->data.empty()) << "reading at the HWM is empty, not an error";
}

TEST_F(PartitionLogTest, FsyncModeExposesRecordsOnlyAfterSync) {
    auto log = open();
    Bytes batch = make_numbered_batch(0, 3);
    const auto appended = log->append(batch, test::header_of(batch));
    ASSERT_TRUE(appended.ok());
    EXPECT_FALSE(appended->visible);
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 0, 3}));
    EXPECT_TRUE(log->has_unsynced_data());
    EXPECT_TRUE(log->read(0, 1000)->data.empty()) << "not visible before the sync";
    EXPECT_EQ(log->read(1, 1000).code(), ErrorCode::offset_out_of_range);

    ASSERT_TRUE(log->sync().ok());
    EXPECT_FALSE(log->has_unsynced_data());
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 3, 3}));
    EXPECT_EQ(values_in(log->read(0, 1000)->data),
              (std::vector<std::string>{"value-0", "value-1", "value-2"}));
}

TEST_F(PartitionLogTest, OsBufferedModeExposesRecordsAfterWrite) {
    config_.durability = Durability::os_buffered;
    auto log = open();
    Bytes batch = make_numbered_batch(0, 2);
    const auto appended = log->append(batch, test::header_of(batch));
    ASSERT_TRUE(appended.ok());
    EXPECT_TRUE(appended->visible);
    EXPECT_EQ(log->offsets().high_watermark, 2U);
    EXPECT_EQ(offsets_in(log->read(0, 1000)->data), (std::vector<std::uint64_t>{0, 1}));
}

TEST_F(PartitionLogTest, AssignsContiguousOffsetsAndRewritesBatch) {
    auto log = open();
    EXPECT_EQ(append(*log, 5), 0U);
    EXPECT_EQ(append(*log, 1), 5U);
    Bytes batch = make_numbered_batch(999, 4);  // producer-supplied base is ignored
    const auto r = log->append(batch, test::header_of(batch));
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r->base_offset, 6U);
    EXPECT_EQ(test::header_of(batch).base_offset, 6U) << "batch bytes carry the assigned offset";
    EXPECT_TRUE(record::validate_batch(batch, record::BatchLimits{}, ErrorCode::corrupt_data).ok())
        << "checksum recomputed after the rewrite";
    EXPECT_EQ(log->offsets().log_end_offset, 10U);
}

TEST_F(PartitionLogTest, RollsBySizeAndReadsAcrossSegments) {
    auto log = open();
    for (int i = 0; i < 40; ++i) {
        append(*log, 10);
        ASSERT_TRUE(log->sync().ok());
    }
    EXPECT_GT(log->segment_count(), 3U);
    const auto all = read_all(*log, 0);
    ASSERT_EQ(all.size(), 400U);
    for (std::uint64_t i = 0; i < all.size(); ++i) {
        ASSERT_EQ(all[i], i);
    }
    // Starting mid-batch returns the containing batch; the reader skips the
    // records before its start offset.
    EXPECT_EQ(read_all(*log, 237).front(), 237U);
}

TEST_F(PartitionLogTest, RollsByAgeMeasuredFromFirstAppend) {
    config_.segment_ms = 60'000;
    auto log = open();
    clock_.advance(2min);
    ASSERT_TRUE(log->roll_if_due().ok());
    EXPECT_EQ(log->segment_count(), 1U) << "an empty segment is never rolled";
    append(*log, 1);  // the segment's age starts now, not at its creation
    ASSERT_TRUE(log->sync().ok());
    clock_.advance(30s);
    ASSERT_TRUE(log->roll_if_due().ok());
    EXPECT_EQ(log->segment_count(), 1U);
    clock_.advance(90s);
    ASSERT_TRUE(log->roll_if_due().ok());
    EXPECT_EQ(log->segment_count(), 2U);
    EXPECT_EQ(log->offsets().high_watermark, 1U);
}

TEST_F(PartitionLogTest, RestartRecoversEverySyncedRecord) {
    {
        auto log = open();
        for (int i = 0; i < 25; ++i) {
            append(*log, 7);
        }
        ASSERT_TRUE(log->sync().ok());
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    EXPECT_FALSE(rec.created);
    EXPECT_GT(rec.segments, 1U);
    EXPECT_EQ(rec.truncated_bytes, 0U);
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 175, 175}));
    EXPECT_EQ(read_all(*log, 0).size(), 175U);
    EXPECT_EQ(append(*log, 1), 175U) << "appends continue after recovery";
}

TEST_F(PartitionLogTest, RestartTruncatesTornTailOfActiveSegment) {
    std::filesystem::path active;
    {
        auto log = open();
        append(*log, 3);
        append(*log, 3);
        ASSERT_TRUE(log->sync().ok());
    }
    active = dir_.path() / segment_file_name(0);
    {
        auto f = fs_.open(active, io::OpenMode::read_write).value();
        const std::uint64_t size = f->size().value();
        ASSERT_TRUE(f->truncate(size - 5).ok());
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    EXPECT_EQ(log->state(), PartitionState::healthy);
    EXPECT_GT(rec.truncated_bytes, 0U);
    ASSERT_FALSE(rec.notes.empty());
    EXPECT_NE(rec.notes.back().find("truncated"), std::string::npos);
    EXPECT_EQ(log->offsets().high_watermark, 3U);
}

TEST_F(PartitionLogTest, RemovesLeftoversAndIgnoresUnknownFiles) {
    {
        auto log = open();
        append(*log, 1);
        ASSERT_TRUE(log->sync().ok());
    }
    for (const char* name : {"00000000000000000500.log.deleted", "00000000000000000000.idx.tmp",
                             "00000000000000000777.idx"}) {
        ASSERT_TRUE(fs_.open(dir_ / name, io::OpenMode::create_exclusive).ok());
    }
    ASSERT_TRUE(fs_.open(dir_ / "operator-notes.txt", io::OpenMode::create_exclusive).ok());

    PartitionRecovery rec;
    auto log = open(&rec);
    EXPECT_EQ(log->state(), PartitionState::healthy);
    EXPECT_EQ(rec.files_removed, 3U);
    EXPECT_FALSE(fs_.exists(dir_ / "00000000000000000777.idx").value());
    EXPECT_TRUE(fs_.exists(dir_ / "operator-notes.txt").value());
    EXPECT_EQ(log->offsets().high_watermark, 1U);
}

TEST_F(PartitionLogTest, CorruptSealedSegmentFailsPartitionAtOpen) {
    {
        auto log = open();
        for (int i = 0; i < 20; ++i) {
            append(*log, 10);
        }
        ASSERT_TRUE(log->sync().ok());
        ASSERT_GT(log->segment_count(), 2U);
    }
    {
        // Damage the final batch of the first (sealed) segment.
        auto f = fs_.open(dir_ / segment_file_name(0), io::OpenMode::read_write).value();
        const std::uint64_t size = f->size().value();
        ASSERT_TRUE(f->write_at(size - 3, as_bytes("###")).ok());
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_NE(log->failure_reason().find("corrupt_data"), std::string::npos);
    EXPECT_EQ(log->read(0, 100).code(), ErrorCode::partition_unavailable);
    Bytes batch = make_numbered_batch(0, 1);
    EXPECT_EQ(log->append(batch, test::header_of(batch)).code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(log->sync().code(), ErrorCode::partition_unavailable);
}

TEST_F(PartitionLogTest, MissingMiddleSegmentIsDetectedAsGap) {
    std::vector<std::string> names;
    {
        auto log = open();
        for (int i = 0; i < 20; ++i) {
            append(*log, 10);
        }
        ASSERT_TRUE(log->sync().ok());
        ASSERT_GE(log->segment_count(), 3U);
    }
    const std::vector<std::string> listing = fs_.list_directory(dir_.path()).value();
    for (const auto& n : listing) {
        if (parse_segment_file_name(n)) {
            names.push_back(n);
        }
    }
    ASSERT_TRUE(fs_.remove_file(dir_ / names[1]).ok());
    auto log = open();
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_NE(log->failure_reason().find("next segment starts at"), std::string::npos);
}

TEST_F(PartitionLogTest, ReadThatFindsCorruptionFailsThePartition) {
    auto log = open();
    append(*log, 2);
    ASSERT_TRUE(log->sync().ok());
    {
        auto f = fs_.open(dir_ / segment_file_name(0), io::OpenMode::read_write).value();
        ASSERT_TRUE(f->write_at(f->size().value() - 2, as_bytes("##")).ok());
    }
    EXPECT_EQ(log->read(0, 1000).code(), ErrorCode::corrupt_data);
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_EQ(log->read(0, 1000).code(), ErrorCode::partition_unavailable);
}

TEST_F(PartitionLogTest, RetentionBySizeRemovesOldestSealedSegments) {
    auto log = open();
    for (int i = 0; i < 30; ++i) {
        append(*log, 10);
        ASSERT_TRUE(log->sync().ok());
    }
    const std::size_t before = log->segment_count();
    const std::uint64_t size_before = log->size_bytes();
    const auto r = log->apply_retention(RetentionPolicy{.retention_bytes = 6000});
    ASSERT_TRUE(r.ok());
    EXPECT_TRUE(r->errors.empty());
    EXPECT_GT(r->segments_removed, 0U);
    EXPECT_EQ(log->segment_count(), before - r->segments_removed);
    EXPECT_GE(log->size_bytes(), 6000U) << "retention keeps at least retention_bytes";
    EXPECT_EQ(log->size_bytes(), size_before - r->bytes_removed);

    const PartitionOffsets o = log->offsets();
    EXPECT_EQ(o.log_start_offset, r->log_start_offset);
    EXPECT_GT(o.log_start_offset, 0U);
    EXPECT_EQ(log->read(0, 100).code(), ErrorCode::offset_out_of_range);
    EXPECT_EQ(read_all(*log, o.log_start_offset).size(), o.high_watermark - o.log_start_offset);

    // Offsets are never reused after retention.
    EXPECT_EQ(append(*log, 1), o.log_end_offset);
}

TEST_F(PartitionLogTest, RetentionByTimeNeverRemovesActiveSegment) {
    auto log = open();
    for (int i = 0; i < 12; ++i) {
        append(*log, 10);
        ASSERT_TRUE(log->sync().ok());
    }
    clock_.advance(1h);
    const auto r = log->apply_retention(RetentionPolicy{.retention_ms = 60'000});
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(log->segment_count(), 1U) << "only the active segment remains";
    const std::uint64_t start = log->offsets().log_start_offset;
    EXPECT_GT(start, 0U);
    EXPECT_EQ(read_all(*log, start).size(), log->offsets().high_watermark - start);
    // A restart sees the same log start: removal was durable.
    log.reset();
    EXPECT_EQ(open()->offsets().log_start_offset, start);
}

TEST_F(PartitionLogTest, RetentionKeepsSegmentsWithRecentRecords) {
    auto log = open();
    for (int i = 0; i < 12; ++i) {
        append(*log, 10);
        ASSERT_TRUE(log->sync().ok());
    }
    const auto r = log->apply_retention(RetentionPolicy{.retention_ms = 60'000});
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r->segments_removed, 0U);
    EXPECT_EQ(log->offsets().log_start_offset, 0U);
}

TEST_F(PartitionLogTest, RetentionBelowOffsetRemovesOnlyFullyCoveredSegments) {
    auto log = open();
    for (int i = 0; i < 30; ++i) {
        append(*log, 10);
        ASSERT_TRUE(log->sync().ok());
    }
    ASSERT_GT(log->segment_count(), 3U);
    const auto r = log->apply_retention(RetentionPolicy{.remove_before_offset = 125});
    ASSERT_TRUE(r.ok());
    const std::uint64_t start = log->offsets().log_start_offset;
    EXPECT_GT(start, 0U);
    EXPECT_LE(start, 125U) << "the segment containing offset 125 is kept";
    EXPECT_TRUE(log->read(125, 100).ok());

    const auto all = log->apply_retention(RetentionPolicy{.remove_before_offset = 1'000'000});
    ASSERT_TRUE(all.ok());
    EXPECT_EQ(log->segment_count(), 1U) << "the active segment is never removed";
}

TEST_F(PartitionLogTest, RetentionStopsWithoutMovingLogStartWhenRenameFails) {
    test::FaultInjectionFileSystem faulty(fs_);
    PartitionRecovery rec;
    auto log = PartitionLog::open(faulty, dir_.path(), config_, clock_, rec).value();
    for (int i = 0; i < 30; ++i) {
        Bytes batch = make_numbered_batch(0, 10);
        ASSERT_TRUE(log->append(batch, test::header_of(batch)).ok());
        ASSERT_TRUE(log->sync().ok());
    }
    const std::size_t segments = log->segment_count();
    faulty.add_rule({.op = test::FsOp::rename, .path_contains = ".log"});
    const auto r = log->apply_retention(RetentionPolicy{.retention_bytes = 1});
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r->segments_removed, 0U);
    ASSERT_EQ(r->errors.size(), 1U);
    EXPECT_EQ(log->segment_count(), segments);
    EXPECT_EQ(log->offsets().log_start_offset, 0U) << "the log start never runs ahead of files";
    EXPECT_TRUE(log->read(0, 100).ok());
    // A restart agrees with the in-memory state.
    log.reset();
    EXPECT_EQ(open()->offsets().log_start_offset, 0U);
}

TEST_F(PartitionLogTest, ReaderPinnedBeforeRetentionStillReadsRemovedSegment) {
    auto log = open();
    for (int i = 0; i < 20; ++i) {
        append(*log, 10);
        ASSERT_TRUE(log->sync().ok());
    }
    // Simulates a fetch that resolved its segment just before retention: the
    // FetchResult is produced from the pinned segment after its files are gone.
    const auto before = log->read(0, 1U << 20U);
    ASSERT_TRUE(before.ok());
    ASSERT_TRUE(log->apply_retention(RetentionPolicy{.retention_bytes = 1}).ok());
    EXPECT_EQ(values_in(before->data).front(), "v-0");
    EXPECT_EQ(log->read(0, 100).code(), ErrorCode::offset_out_of_range);
}

TEST_F(PartitionLogTest, OffsetForTimestampAcrossSegments) {
    auto log = open();
    for (int i = 0; i < 30; ++i) {
        append(*log, 10);  // records of batch i carry timestamps t0 + 1000i + [0, 10)
        ASSERT_TRUE(log->sync().ok());
        clock_.advance(1s);
    }
    const std::int64_t t0 = clock_.wall_time_ms() - 30'000;
    EXPECT_EQ(log->offset_for_timestamp(0).value(), 0U);
    EXPECT_EQ(log->offset_for_timestamp(t0 + 15'000).value(), 150U);
    EXPECT_EQ(log->offset_for_timestamp(t0 + 15'005).value(), 155U) << "record granularity";
    EXPECT_EQ(log->offset_for_timestamp(t0 + 29'009).value(), 299U);
    EXPECT_FALSE(log->offset_for_timestamp(t0 + 29'010).value().has_value());
}

TEST_F(PartitionLogTest, ConfigValidation) {
    EXPECT_TRUE(PartitionConfig{}.validate().ok());
    EXPECT_FALSE((PartitionConfig{.segment_bytes = 10}).validate().ok());
    EXPECT_FALSE((PartitionConfig{.segment_bytes = kMaxSegmentBytes + 1}).validate().ok());
    EXPECT_FALSE((PartitionConfig{.segment_ms = 0}).validate().ok());
    EXPECT_FALSE((PartitionConfig{.index_interval_bytes = 0}).validate().ok());
    config_.segment_bytes = 1;
    PartitionRecovery rec;
    EXPECT_EQ(PartitionLog::open(fs_, dir_.path(), config_, clock_, rec).code(),
              ErrorCode::invalid_argument);
}

// The bytes of a pinned view, decoded: every offset it holds.
std::vector<std::uint64_t> offsets_pinned(const PinnedLog& pinned) {
    std::vector<std::uint64_t> out;
    for (const PinnedSegment& seg : pinned.segments) {
        Bytes bytes(seg.length);
        EXPECT_TRUE(seg.segment->read_raw(0, bytes).ok());
        const std::vector<std::uint64_t> in_segment =
            offsets_in(ByteSpan(bytes).subspan(kSegmentHeaderSize));
        out.insert(out.end(), in_segment.begin(), in_segment.end());
    }
    return out;
}

TEST_F(PartitionLogTest, PinnedViewHoldsExactlyTheVisibleRecords) {
    auto log = open();
    for (int i = 0; i < 40; ++i) {
        append(*log, 3);
    }
    ASSERT_TRUE(log->sync().ok());
    append(*log, 3);  // written, not yet durable, so not visible
    ASSERT_GT(log->segment_count(), 1U);

    const Result<PinnedLog> pinned = log->pin_visible();
    ASSERT_TRUE(pinned.ok()) << pinned.error().to_string();
    EXPECT_EQ(pinned->log_start_offset, 0U);
    EXPECT_EQ(pinned->high_watermark, 120U);
    std::vector<std::uint64_t> expected(120);
    std::iota(expected.begin(), expected.end(), 0U);
    EXPECT_EQ(offsets_pinned(*pinned), expected);
    for (std::size_t i = 0; i + 1 < pinned->segments.size(); ++i) {
        EXPECT_TRUE(pinned->segments[i].sealed);
        EXPECT_EQ(pinned->segments[i].length, pinned->segments[i].segment->size_bytes());
    }
    EXPECT_FALSE(pinned->segments.back().sealed);

    // An index encoded from a sealed segment is the one it writes to disk.
    const PinnedSegment& first = pinned->segments.front();
    const auto on_disk =
        io::read_file(fs_, dir_.path() / index_file_name(first.segment->base_offset()), 1U << 20U);
    ASSERT_TRUE(on_disk.ok());
    EXPECT_EQ(first.segment->encode_index(), *on_disk);
}

TEST_F(PartitionLogTest, PinnedViewSurvivesRetentionOfItsSegments) {
    auto log = open();
    for (int i = 0; i < 20; ++i) {
        append(*log, 3);
    }
    ASSERT_TRUE(log->sync().ok());
    const Result<PinnedLog> pinned = log->pin_visible();
    ASSERT_TRUE(pinned.ok());
    const std::vector<std::uint64_t> before = offsets_pinned(*pinned);

    const auto removed = log->apply_retention(RetentionPolicy{.retention_bytes = 1});
    ASSERT_TRUE(removed.ok());
    ASSERT_GT(log->offsets().log_start_offset, 0U) << "retention removed pinned segments";
    EXPECT_EQ(offsets_pinned(*pinned), before) << "unlinked files stay readable through the pin";
}

TEST_F(PartitionLogTest, FailedPartitionCannotBePinned) {
    test::FaultInjectionFileSystem faulty(fs_);
    faulty.add_rule({.op = test::FsOp::sync_data, .code = ErrorCode::io_error});
    PartitionRecovery rec;
    auto log = PartitionLog::open(faulty, dir_.path(), config_, clock_, rec);
    ASSERT_TRUE(log.ok());
    append(**log, 1);
    EXPECT_FALSE((*log)->sync().ok());
    EXPECT_EQ((*log)->pin_visible().code(), ErrorCode::partition_unavailable);
}

}  // namespace
}  // namespace rivet::storage
