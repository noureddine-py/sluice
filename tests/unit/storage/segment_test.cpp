#include "storage/segment.hpp"

#include <algorithm>

#include <gtest/gtest.h>

#include "record/batch_builder.hpp"
#include "support/batches.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage {
namespace {

using test::make_numbered_batch;
using test::offsets_in;
using test::values_in;

class SegmentTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir dir_;
    SegmentOptions options_{.index_interval_bytes = 256};

    std::shared_ptr<Segment> create(std::uint64_t base = 0) {
        auto seg = Segment::create(fs_, dir_.path(), base, 1'000, options_);
        EXPECT_TRUE(seg.ok()) << seg.error().to_string();
        return std::move(seg).value();
    }

    // Appends `batches` batches of `per_batch` records and returns the byte
    // position at which each batch starts.
    std::vector<std::uint64_t> fill(Segment& seg, int batches, std::uint32_t per_batch) {
        std::vector<std::uint64_t> starts;
        for (int i = 0; i < batches; ++i) {
            const Bytes b = make_numbered_batch(seg.next_offset(), per_batch, "v",
                                                1'000 + static_cast<std::int64_t>(i) * 10);
            starts.push_back(seg.size_bytes());
            EXPECT_TRUE(seg.append(b, test::header_of(b)).ok());
        }
        return starts;
    }

    std::filesystem::path log_path(std::uint64_t base = 0) const {
        return dir_.path() / segment_file_name(base);
    }

    void overwrite(std::uint64_t position, ByteSpan bytes) {
        auto f = fs_.open(log_path(), io::OpenMode::read_write).value();
        ASSERT_TRUE(f->write_at(position, bytes).ok());
    }

    void truncate_file(std::uint64_t size) {
        auto f = fs_.open(log_path(), io::OpenMode::read_write).value();
        ASSERT_TRUE(f->truncate(size).ok());
    }

    std::uint64_t file_size() const {
        return fs_.open(log_path(), io::OpenMode::read_only).value()->size().value();
    }

    Result<std::shared_ptr<Segment>> reopen_active(SegmentRecovery& rec) {
        return Segment::open_active(fs_, dir_.path(), 0, 5'000, options_, rec);
    }
};

TEST(SegmentNames, FormatAndParse) {
    EXPECT_EQ(segment_file_name(52311), "00000000000000052311.log");
    EXPECT_EQ(index_file_name(0), "00000000000000000000.idx");
    EXPECT_EQ(parse_segment_file_name("00000000000000052311.log"), 52311U);
    EXPECT_EQ(parse_segment_file_name("18446744073709551615.log"), 18446744073709551615ULL);
    EXPECT_FALSE(parse_segment_file_name("18446744073709551616.log")) << "overflow";
    EXPECT_FALSE(parse_segment_file_name("0000000000000005231.log")) << "19 digits";
    EXPECT_FALSE(parse_segment_file_name("00000000000000052311.idx"));
    EXPECT_FALSE(parse_segment_file_name("0000000000000005231a.log"));
    EXPECT_FALSE(parse_segment_file_name("00000000000000052311.log.deleted"));
    EXPECT_FALSE(parse_segment_file_name("../../etc/passwd.log"));
}

TEST_F(SegmentTest, NewSegmentIsEmptyAndExclusive) {
    auto seg = create(100);
    EXPECT_EQ(seg->base_offset(), 100U);
    EXPECT_EQ(seg->next_offset(), 100U);
    EXPECT_EQ(seg->size_bytes(), kSegmentHeaderSize);
    EXPECT_FALSE(seg->sealed());
    EXPECT_FALSE(seg->max_timestamp_ms().has_value());
    EXPECT_EQ(Segment::create(fs_, dir_.path(), 100, 1, options_).code(),
              ErrorCode::already_exists);
}

TEST_F(SegmentTest, AppendThenReadEveryOffset) {
    auto seg = create();
    fill(*seg, 20, 5);  // offsets 0..99
    ASSERT_EQ(seg->next_offset(), 100U);
    const std::uint64_t end = seg->size_bytes();
    for (std::uint64_t offset = 0; offset < 100; ++offset) {
        const auto r = seg->read(offset, 1, end);
        ASSERT_TRUE(r.ok()) << offset << ": " << r.error().to_string();
        EXPECT_EQ(r->batch_count, 1U) << "budget of one byte still returns one batch";
        EXPECT_LE(r->first_offset, offset);
        EXPECT_GT(r->next_offset, offset);
        EXPECT_EQ(r->first_offset % 5, 0U) << "whole batches only";
    }
}

TEST_F(SegmentTest, ReadHonoursByteBudgetAndEndPosition) {
    auto seg = create();
    const auto starts = fill(*seg, 10, 4);
    const std::uint64_t batch_size = starts[1] - starts[0];

    const auto three =
        seg->read(0, static_cast<std::uint32_t>(batch_size * 3 + 10), seg->size_bytes());
    ASSERT_TRUE(three.ok());
    EXPECT_EQ(three->batch_count, 3U);
    EXPECT_EQ(offsets_in(three->data).size(), 12U);
    EXPECT_EQ(three->next_offset, 12U);
    EXPECT_EQ(three->end_position, starts[3]);

    // Only the first five batches are visible.
    const auto visible = seg->read(8, 1U << 20U, starts[5]);
    ASSERT_TRUE(visible.ok());
    EXPECT_EQ(visible->first_offset, 8U);
    EXPECT_EQ(visible->next_offset, 20U);
    EXPECT_EQ(seg->read(20, 1U << 20U, starts[5]).code(), ErrorCode::offset_out_of_range);
}

TEST_F(SegmentTest, ReadReturnsTheExactBytesAppended) {
    auto seg = create();
    const Bytes b = test::make_batch(0, {"alpha", "", "gamma"});
    ASSERT_TRUE(seg->append(b, test::header_of(b)).ok());
    const auto r = seg->read(1, 4096, seg->size_bytes());
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r->data, b);
    EXPECT_EQ(values_in(r->data), (std::vector<std::string>{"alpha", "", "gamma"}));
}

TEST_F(SegmentTest, ReadDetectsChecksumCorruption) {
    auto seg = create();
    const auto starts = fill(*seg, 3, 2);
    // Damage a record value inside the second batch.
    overwrite(starts[1] + 80, as_bytes("X"));
    EXPECT_TRUE(seg->read(0, 1, seg->size_bytes()).ok());
    const auto r = seg->read(2, 1, seg->size_bytes());
    ASSERT_FALSE(r.ok());
    EXPECT_EQ(r.code(), ErrorCode::corrupt_data);
    EXPECT_NE(r.error().message().find("checksum mismatch"), std::string::npos);
}

TEST_F(SegmentTest, OffsetForTimestamp) {
    auto seg = create();
    fill(*seg, 10, 3);  // batch i has max timestamp 1000 + 10i + 2
    const std::uint64_t end = seg->size_bytes();
    EXPECT_EQ(seg->offset_for_timestamp(0, end).value(), 0U);
    EXPECT_EQ(seg->offset_for_timestamp(1002, end).value(), 2U) << "the record, not its batch";
    EXPECT_EQ(seg->offset_for_timestamp(1003, end).value(), 3U);
    EXPECT_EQ(seg->offset_for_timestamp(1050, end).value(), 15U);
    EXPECT_EQ(seg->offset_for_timestamp(1091, end).value(), 28U) << "record granularity";
    EXPECT_EQ(seg->offset_for_timestamp(1092, end).value(), 29U);
    EXPECT_FALSE(seg->offset_for_timestamp(1093, end).value().has_value());
}

TEST_F(SegmentTest, SealedSegmentReopensFromStoredIndex) {
    {
        auto seg = create();
        fill(*seg, 30, 2);
        ASSERT_TRUE(seg->seal().ok());
        EXPECT_TRUE(seg->sealed());
        ASSERT_TRUE(seg->write_index().ok());
    }
    SegmentRecovery rec;
    const auto seg = Segment::open_sealed(fs_, dir_.path(), 0, options_, rec);
    ASSERT_TRUE(seg.ok()) << seg.error().to_string();
    EXPECT_FALSE(rec.index_rebuilt);
    EXPECT_TRUE(rec.index_error.empty());
    EXPECT_EQ((*seg)->next_offset(), 60U);
    EXPECT_EQ((*seg)->max_timestamp_ms(), 1'000 + 29 * 10 + 1);
    EXPECT_TRUE((*seg)->sealed());
    EXPECT_EQ(offsets_in((*seg)->read(59, 1, (*seg)->size_bytes())->data).back(), 59U);
}

TEST_F(SegmentTest, SealedSegmentRebuildsMissingOrBadIndex) {
    {
        auto seg = create();
        fill(*seg, 30, 2);
        ASSERT_TRUE(seg->seal().ok());
        ASSERT_TRUE(seg->write_index().ok());
    }
    const auto idx = dir_.path() / index_file_name(0);
    {
        auto f = fs_.open(idx, io::OpenMode::read_write).value();
        ASSERT_TRUE(f->write_at(40, as_bytes("garbage")).ok());
    }
    SegmentRecovery rec;
    auto seg = Segment::open_sealed(fs_, dir_.path(), 0, options_, rec);
    ASSERT_TRUE(seg.ok()) << seg.error().to_string();
    EXPECT_TRUE(rec.index_rebuilt);
    EXPECT_NE(rec.index_error.find("checksum"), std::string::npos);
    EXPECT_EQ((*seg)->next_offset(), 60U);

    // The rebuilt index was written back and is accepted next time.
    SegmentRecovery again;
    ASSERT_TRUE(Segment::open_sealed(fs_, dir_.path(), 0, options_, again).ok());
    EXPECT_FALSE(again.index_rebuilt);

    ASSERT_TRUE(fs_.remove_file(idx).ok());
    SegmentRecovery missing;
    ASSERT_TRUE(Segment::open_sealed(fs_, dir_.path(), 0, options_, missing).ok());
    EXPECT_TRUE(missing.index_rebuilt);
    EXPECT_TRUE(missing.index_error.empty());
}

// An index can pass its own checksums and still be wrong (for example if
// written by a buggy or older tool). It must never be the authority: the
// segment rebuilds it from the log instead of failing.
TEST_F(SegmentTest, IndexThatDisagreesWithTheLogIsRebuiltNotTrusted) {
    std::vector<std::uint64_t> starts;
    {
        auto seg = create();
        starts = fill(*seg, 30, 2);
        ASSERT_TRUE(seg->seal().ok());
    }
    const std::uint64_t size = file_size();
    // Entries whose positions are off by one byte: valid checksums, wrong data.
    OffsetIndex lying(0, options_.index_interval_bytes);
    for (std::size_t i = 0; i < starts.size(); ++i) {
        const std::uint64_t pos = i == 0 ? starts[i] : starts[i] + 1;
        lying.on_batch(i * 2, static_cast<std::uint32_t>(pos), 100, 1000);
    }
    ASSERT_TRUE(io::write_file_atomically(fs_, dir_.path() / index_file_name(0),
                                          lying.encode(static_cast<std::uint32_t>(size)))
                    .ok());
    SegmentRecovery rec;
    const auto seg = Segment::open_sealed(fs_, dir_.path(), 0, options_, rec);
    ASSERT_TRUE(seg.ok()) << seg.error().to_string();
    EXPECT_TRUE(rec.index_rebuilt);
    EXPECT_NE(rec.index_error.find("disagrees with the log"), std::string::npos);
    EXPECT_EQ((*seg)->next_offset(), 60U);
    for (std::uint64_t o = 0; o < 60; o += 7) {
        EXPECT_EQ(offsets_in((*seg)->read(o, 1, (*seg)->size_bytes())->data).front(), o - o % 2);
    }
}

TEST_F(SegmentTest, ReadThroughAMisdirectingIndexEntryFallsBackToTheLog) {
    std::vector<std::uint64_t> starts;
    {
        auto seg = create();
        starts = fill(*seg, 30, 2);
        ASSERT_TRUE(seg->seal().ok());
    }
    // Only an interior entry lies; the last one is right, so open_sealed's
    // tail check passes and the lie is met by a read.
    OffsetIndex lying(0, options_.index_interval_bytes);
    for (std::size_t i = 0; i < starts.size(); ++i) {
        const bool lie = i == 12;  // entries fall on every third batch
        lying.on_batch(i * 2, static_cast<std::uint32_t>(lie ? starts[i] + 3 : starts[i]), 100,
                       1000);
    }
    ASSERT_TRUE(io::write_file_atomically(fs_, dir_.path() / index_file_name(0),
                                          lying.encode(static_cast<std::uint32_t>(file_size())))
                    .ok());
    SegmentRecovery rec;
    auto seg = Segment::open_sealed(fs_, dir_.path(), 0, options_, rec).value();
    const auto entries = lying.entries();
    const auto it = std::find_if(entries.begin(), entries.end(),
                                 [&](const IndexEntry& e) { return e.relative_offset == 24; });
    ASSERT_NE(it, entries.end());
    ASSERT_EQ(it->position, starts[12] + 3) << "the lying entry is in the index";
    const std::uint64_t target = it->relative_offset;
    const auto r = seg->read(target, 1, seg->size_bytes());
    ASSERT_TRUE(r.ok()) << r.error().to_string();
    EXPECT_EQ(offsets_in(r->data).front(), target);
}

TEST_F(SegmentTest, SealedSegmentWithDamagedTailIsCorrupt) {
    std::uint64_t last_start = 0;
    {
        auto seg = create();
        last_start = fill(*seg, 10, 2).back();
        ASSERT_TRUE(seg->seal().ok());
    }
    truncate_file(last_start + 70);  // tear the final batch
    SegmentRecovery rec;
    const auto seg = Segment::open_sealed(fs_, dir_.path(), 0, options_, rec);
    ASSERT_FALSE(seg.ok());
    EXPECT_EQ(seg.code(), ErrorCode::corrupt_data);
    EXPECT_NE(seg.error().message().find("sealed segment is damaged"), std::string::npos);
}

TEST_F(SegmentTest, SealedSegmentHeaderMustMatchFileName) {
    {
        auto seg = create(500);
        fill(*seg, 1, 1);
        ASSERT_TRUE(seg->seal().ok());
    }
    ASSERT_TRUE(
        fs_.rename(dir_.path() / segment_file_name(500), dir_.path() / segment_file_name(400))
            .ok());
    SegmentRecovery rec;
    const auto seg = Segment::open_sealed(fs_, dir_.path(), 400, options_, rec);
    ASSERT_FALSE(seg.ok());
    EXPECT_NE(seg.error().message().find("does not match file name"), std::string::npos);
}

TEST_F(SegmentTest, ActiveSegmentRecoversCleanly) {
    {
        auto seg = create();
        fill(*seg, 12, 3);
        ASSERT_TRUE(seg->sync().ok());
    }
    SegmentRecovery rec;
    auto seg = reopen_active(rec);
    ASSERT_TRUE(seg.ok()) << seg.error().to_string();
    EXPECT_EQ(rec.truncated_bytes, 0U);
    EXPECT_EQ((*seg)->next_offset(), 36U);
    EXPECT_EQ((*seg)->created_ms(), 1'000) << "creation time comes from the header";

    // Appending continues the sequence after recovery.
    const Bytes b = make_numbered_batch(36, 2);
    ASSERT_TRUE((*seg)->append(b, test::header_of(b)).ok());
    EXPECT_EQ((*seg)->next_offset(), 38U);
}

TEST_F(SegmentTest, TornTailIsTruncatedAtEveryCutPoint) {
    std::vector<std::uint64_t> starts;
    std::uint64_t full = 0;
    {
        auto seg = create();
        starts = fill(*seg, 4, 3);
        full = seg->size_bytes();
    }
    const std::uint64_t last = starts.back();
    // Cut inside the last batch's header and payload at every byte.
    for (std::uint64_t cut = last + 1; cut < full; ++cut) {
        truncate_file(cut);
        SegmentRecovery rec;
        auto seg = reopen_active(rec);
        ASSERT_TRUE(seg.ok()) << "cut " << cut << ": " << seg.error().to_string();
        EXPECT_EQ((*seg)->next_offset(), 9U) << "cut " << cut;
        EXPECT_EQ(rec.truncated_bytes, cut - last);
        EXPECT_FALSE(rec.truncation_reason.empty());
        EXPECT_EQ(file_size(), last);
        // Restore the torn bytes for the next iteration.
        const Bytes b = make_numbered_batch(9, 3, "v", 1'030);
        ASSERT_TRUE((*seg)->append(b, test::header_of(b)).ok());
        ASSERT_EQ(file_size(), full);
    }
}

TEST_F(SegmentTest, ZeroFilledTailIsTruncated) {
    std::uint64_t end = 0;
    {
        auto seg = create();
        fill(*seg, 3, 2);
        end = seg->size_bytes();
    }
    overwrite(end, Bytes(4096));
    SegmentRecovery rec;
    auto seg = reopen_active(rec);
    ASSERT_TRUE(seg.ok());
    EXPECT_EQ(rec.truncated_bytes, 4096U);
    EXPECT_EQ((*seg)->next_offset(), 6U);
}

TEST_F(SegmentTest, ChecksumFailureInFinalBatchIsATornTail) {
    std::vector<std::uint64_t> starts;
    {
        auto seg = create();
        starts = fill(*seg, 3, 2);
    }
    overwrite(starts.back() + 90, as_bytes("#"));
    SegmentRecovery rec;
    auto seg = reopen_active(rec);
    ASSERT_TRUE(seg.ok());
    EXPECT_EQ((*seg)->next_offset(), 4U);
    EXPECT_NE(rec.truncation_reason.find("checksum mismatch"), std::string::npos);
}

TEST_F(SegmentTest, DamageFollowedByValidBatchIsMidLogCorruption) {
    std::vector<std::uint64_t> starts;
    std::uint64_t size_before = 0;
    {
        auto seg = create();
        starts = fill(*seg, 5, 2);
        size_before = seg->size_bytes();
    }
    overwrite(starts[1] + 90, as_bytes("#"));
    SegmentRecovery rec;
    const auto seg = reopen_active(rec);
    ASSERT_FALSE(seg.ok());
    EXPECT_EQ(seg.code(), ErrorCode::corrupt_data);
    EXPECT_NE(seg.error().message().find("mid-log corruption"), std::string::npos);
    EXPECT_EQ(file_size(), size_before) << "nothing is truncated on corruption";
}

TEST_F(SegmentTest, CorruptLengthFieldWithValidDataAfterIsCorruption) {
    std::vector<std::uint64_t> starts;
    {
        auto seg = create();
        starts = fill(*seg, 4, 2);
    }
    Bytes huge(4);
    store_u32le(huge.data(), 0x00FFFFFF);
    overwrite(starts[1] + 4, huge);  // batch length now points past EOF
    SegmentRecovery rec;
    EXPECT_EQ(reopen_active(rec).code(), ErrorCode::corrupt_data);
}

TEST_F(SegmentTest, OutOfSequenceBatchIsDetected) {
    {
        auto seg = create();
        fill(*seg, 2, 2);
    }
    // A valid batch with the wrong base offset where offset 4 is expected.
    std::uint64_t end = file_size();
    const Bytes stray = make_numbered_batch(99, 1);
    overwrite(end, stray);
    SegmentRecovery rec;
    auto seg = reopen_active(rec);
    // The stray batch is the last thing in the file, so it is treated as a torn
    // tail; the expected-offset check is what rejects it.
    ASSERT_TRUE(seg.ok());
    EXPECT_NE(rec.truncation_reason.find("expected 4"), std::string::npos);
    EXPECT_EQ((*seg)->next_offset(), 4U);
}

TEST_F(SegmentTest, InterruptedCreationIsReinitialised) {
    { (void)create(); }
    truncate_file(10);
    SegmentRecovery rec;
    auto seg = reopen_active(rec);
    ASSERT_TRUE(seg.ok()) << seg.error().to_string();
    EXPECT_TRUE(rec.header_rewritten);
    EXPECT_EQ((*seg)->next_offset(), 0U);
    EXPECT_EQ(file_size(), kSegmentHeaderSize);
}

TEST_F(SegmentTest, DamagedHeaderWithValidBatchesIsCorruption) {
    {
        auto seg = create();
        fill(*seg, 2, 2);
    }
    overwrite(0, as_bytes("XXXX"));
    SegmentRecovery rec;
    const auto seg = reopen_active(rec);
    ASSERT_FALSE(seg.ok());
    EXPECT_EQ(seg.code(), ErrorCode::corrupt_data);
    EXPECT_NE(seg.error().message().find("header is damaged"), std::string::npos);
}

TEST_F(SegmentTest, UnsupportedSegmentVersionIsRefused) {
    { (void)create(); }
    Bytes v(2);
    store_u16le(v.data(), 7);
    overwrite(4, v);
    SegmentRecovery rec;
    EXPECT_EQ(reopen_active(rec).code(), ErrorCode::unsupported_format);
}

TEST_F(SegmentTest, CompressedBatchesAreStoredServedAndRecoveredUnchanged) {
    std::vector<std::string> values;
    for (int i = 0; i < 100; ++i) {
        values.push_back("compressible payload " + std::string(64, 'z') + std::to_string(i));
    }
    record::BatchBuilder b(record::BatchLimits{}, record::Compression::zstd);
    for (const auto& v : values) {
        ASSERT_TRUE(b.add({.value = as_bytes(v), .timestamp_ms = 5}).ok());
    }
    const Bytes batch = b.finish(0);
    ASSERT_EQ(test::header_of(batch).compression(), record::Compression::zstd);
    {
        auto seg = create();
        ASSERT_TRUE(seg->append(batch, test::header_of(batch)).ok());
        ASSERT_TRUE(seg->sync().ok());
        const auto r = seg->read(50, 1, seg->size_bytes());
        ASSERT_TRUE(r.ok());
        EXPECT_EQ(r->data, batch) << "stored and served as compressed bytes";
    }
    SegmentRecovery rec;
    auto seg = reopen_active(rec);
    ASSERT_TRUE(seg.ok()) << seg.error().to_string();
    EXPECT_EQ(rec.truncated_bytes, 0U);
    EXPECT_EQ((*seg)->next_offset(), 100U);
    EXPECT_EQ(values_in((*seg)->read(0, 1U << 20U, (*seg)->size_bytes())->data), values);
}

TEST_F(SegmentTest, RemovedSegmentStaysReadableThroughPinnedHandle) {
    auto seg = create();
    fill(*seg, 3, 2);
    ASSERT_TRUE(seg->seal().ok());
    ASSERT_TRUE(seg->write_index().ok());
    ASSERT_TRUE(seg->remove_files().ok());
    EXPECT_FALSE(fs_.exists(log_path()).value());
    EXPECT_FALSE(fs_.exists(dir_.path() / index_file_name(0)).value());
    const auto r = seg->read(0, 1U << 20U, seg->size_bytes());
    ASSERT_TRUE(r.ok()) << "open descriptor keeps unlinked data readable";
    EXPECT_EQ(offsets_in(r->data).size(), 6U);
}

}  // namespace
}  // namespace rivet::storage
