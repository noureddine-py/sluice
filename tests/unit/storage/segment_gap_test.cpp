// Declared offset gaps between segments (ADR 0006): the follows_gap header
// flag, how recovery judges discontinuities, and how reads cross a gap.

#include <algorithm>
#include <filesystem>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/crc32c.hpp"
#include "storage/partition_log.hpp"
#include "storage/segment.hpp"
#include "storage/segment_format.hpp"
#include "support/batches.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using test::make_numbered_batch;
using test::offsets_in;

TEST(SegmentHeaderCodec, RoundTripsTheFollowsGapFlag) {
    const SegmentHeader h{.base_offset = 52, .created_ms = 1'700, .flags = kSegmentFlagFollowsGap};
    const Bytes encoded = encode_segment_header(h);
    ASSERT_EQ(encoded.size(), kSegmentHeaderSize);
    const Result<SegmentHeader> decoded = decode_segment_header(encoded, "x.log");
    ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
    EXPECT_EQ(*decoded, h);
    EXPECT_TRUE(decoded->follows_gap());
    EXPECT_FALSE(SegmentHeader{}.follows_gap());
}

TEST(SegmentHeaderCodec, UnknownFlagsAreUnsupportedNotCorrupt) {
    // A checksum-valid header with a flag this build does not define was
    // written deliberately by a newer server; it is not damage.
    const Bytes encoded =
        encode_segment_header(SegmentHeader{.base_offset = 0, .created_ms = 0, .flags = 0x0002});
    const Result<SegmentHeader> decoded = decode_segment_header(encoded, "x.log");
    ASSERT_FALSE(decoded.ok());
    EXPECT_EQ(decoded.code(), ErrorCode::unsupported_format);
    EXPECT_NE(decoded.error().message().find("unknown flags 0x0002"), std::string::npos)
        << decoded.error().message();
}

TEST(SegmentHeaderCodec, ReservedFieldMustStayZero) {
    Bytes encoded = encode_segment_header(SegmentHeader{.base_offset = 7, .created_ms = 1});
    encoded[24] = std::byte{1};
    // Re-seal the checksum so only the reserved field is wrong.
    const std::uint32_t crc = crc32c(ByteSpan(encoded).first(28));
    for (std::size_t i = 0; i < 4; ++i) {
        encoded[28 + i] = static_cast<std::byte>((crc >> (8U * i)) & 0xFFU);
    }
    const Result<SegmentHeader> decoded = decode_segment_header(encoded, "x.log");
    ASSERT_FALSE(decoded.ok());
    EXPECT_EQ(decoded.code(), ErrorCode::corrupt_data);
}

class SegmentGapTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir dir_;
    test::ManualClock clock_;
    PartitionConfig config_{.segment_bytes = 1024, .index_interval_bytes = 256};

    std::unique_ptr<PartitionLog> open(PartitionRecovery* recovery = nullptr) {
        PartitionRecovery local;
        auto log = PartitionLog::open(fs_, dir_.path(), config_, clock_,
                                      recovery != nullptr ? *recovery : local);
        EXPECT_TRUE(log.ok()) << log.error().to_string();
        return std::move(log).value();
    }

    // Writes `batches` batches of 4 records each and closes the log; returns
    // the segment base offsets in order.
    std::vector<std::uint64_t> fill(int batches) {
        {
            auto log = open();
            for (int i = 0; i < batches; ++i) {
                Bytes batch = make_numbered_batch(0, 4, "v", clock_.wall_time_ms());
                EXPECT_TRUE(log->append(batch, test::header_of(batch)).ok());
                EXPECT_TRUE(log->sync().ok());
            }
        }
        return bases();
    }

    std::vector<std::uint64_t> bases() const {
        std::vector<std::uint64_t> out;
        for (const auto& entry : fs::directory_iterator(dir_.path())) {
            if (const auto base = parse_segment_file_name(entry.path().filename().string())) {
                out.push_back(*base);
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    }

    void set_flags(std::uint64_t base, std::uint16_t flags) {
        auto file = fs_.open(dir_.path() / segment_file_name(base), io::OpenMode::read_write);
        ASSERT_TRUE(file.ok()) << file.error().to_string();
        Result<SegmentHeader> header = read_segment_header(**file, base);
        ASSERT_TRUE(header.ok()) << header.error().to_string();
        header->flags = flags;
        ASSERT_TRUE((*file)->write_at(0, encode_segment_header(*header)).ok());
        ASSERT_TRUE((*file)->sync().ok());
    }

    void remove_segment(std::uint64_t base) {
        fs::remove(dir_.path() / segment_file_name(base));
        fs::remove(dir_.path() / index_file_name(base));
    }

    std::vector<std::uint64_t> read_all(const PartitionLog& log, std::uint64_t from) {
        std::vector<std::uint64_t> out;
        for (std::uint64_t at = from;;) {
            const auto r = log.read(at, 300);
            EXPECT_TRUE(r.ok()) << r.error().to_string();
            if (!r.ok() || r->data.empty()) {
                break;
            }
            for (const std::uint64_t o : offsets_in(r->data)) {
                if (o >= at) {
                    out.push_back(o);
                }
            }
            EXPECT_GT(r->next_offset, at) << "reads always make progress";
            at = r->next_offset;
        }
        return out;
    }

    static std::vector<std::uint64_t> range(std::uint64_t from, std::uint64_t to) {
        std::vector<std::uint64_t> out;
        for (std::uint64_t o = from; o < to; ++o) {
            out.push_back(o);
        }
        return out;
    }
};

TEST_F(SegmentGapTest, MissingSegmentWithoutDeclarationFailsThePartition) {
    const std::vector<std::uint64_t> segs = fill(40);
    ASSERT_GE(segs.size(), 4U);
    remove_segment(segs[1]);

    auto log = open();
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_NE(log->failure_reason().find("a segment file is missing"), std::string::npos)
        << log->failure_reason();
}

TEST_F(SegmentGapTest, DeclaredGapIsAcceptedAndSkippedByReads) {
    const std::vector<std::uint64_t> segs = fill(40);
    ASSERT_GE(segs.size(), 4U);
    const std::uint64_t gap_begin = segs[1];
    const std::uint64_t gap_end = segs[2];
    remove_segment(segs[1]);
    set_flags(segs[2], kSegmentFlagFollowsGap);

    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_EQ(rec.gaps, 1U);
    EXPECT_EQ(rec.gap_offsets, gap_end - gap_begin);
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, 160, 160})) << "the log keeps its extent";

    std::vector<std::uint64_t> expected = range(0, gap_begin);
    const std::vector<std::uint64_t> tail = range(gap_end, 160);
    expected.insert(expected.end(), tail.begin(), tail.end());
    EXPECT_EQ(read_all(*log, 0), expected);

    // A read that starts inside the gap is served from the gap's end.
    for (std::uint64_t at = gap_begin; at < gap_end; ++at) {
        const auto r = log->read(at, 300);
        ASSERT_TRUE(r.ok()) << r.error().to_string();
        ASSERT_FALSE(r->data.empty());
        EXPECT_EQ(offsets_in(r->data).front(), gap_end) << "read at " << at;
    }
}

TEST_F(SegmentGapTest, AppendsAfterAGapNeverReuseOffsets) {
    const std::vector<std::uint64_t> segs = fill(40);
    remove_segment(segs[1]);
    set_flags(segs[2], kSegmentFlagFollowsGap);

    auto log = open();
    ASSERT_EQ(log->state(), PartitionState::healthy);
    Bytes batch = make_numbered_batch(0, 2, "new", clock_.wall_time_ms());
    const auto appended = log->append(batch, test::header_of(batch));
    ASSERT_TRUE(appended.ok()) << appended.error().to_string();
    EXPECT_EQ(appended->base_offset, 160U);
}

TEST_F(SegmentGapTest, FlagOnAContiguousSegmentIsHarmless) {
    const std::vector<std::uint64_t> segs = fill(40);
    set_flags(segs[2], kSegmentFlagFollowsGap);
    set_flags(segs[0], kSegmentFlagFollowsGap);  // the first segment has no predecessor

    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_EQ(rec.gaps, 0U);
    EXPECT_EQ(read_all(*log, 0), range(0, 160));
}

TEST_F(SegmentGapTest, GapBeforeTheActiveSegmentIsAccepted) {
    const std::vector<std::uint64_t> segs = fill(40);
    const std::uint64_t last_sealed = segs[segs.size() - 2];
    const std::uint64_t active = segs.back();
    remove_segment(last_sealed);
    set_flags(active, kSegmentFlagFollowsGap);

    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_EQ(rec.gaps, 1U);
    const auto r = log->read(last_sealed, 300);
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(offsets_in(r->data).front(), active);
}

TEST_F(SegmentGapTest, UnknownFlagFailsThePartitionAsUnsupported) {
    const std::vector<std::uint64_t> segs = fill(40);
    set_flags(segs[1], 0x0004);

    auto log = open();
    EXPECT_EQ(log->state(), PartitionState::failed);
    EXPECT_NE(log->failure_reason().find("unknown flags"), std::string::npos)
        << log->failure_reason();
}

TEST_F(SegmentGapTest, RetentionRemovesSegmentsBeforeAGap) {
    const std::vector<std::uint64_t> segs = fill(40);
    remove_segment(segs[1]);
    set_flags(segs[2], kSegmentFlagFollowsGap);

    auto log = open();
    ASSERT_EQ(log->state(), PartitionState::healthy);
    // Keep only what fits in two segments' worth of bytes: the segment before
    // the gap goes first, and the log start moves past the gap.
    const auto removed = log->apply_retention(RetentionPolicy{.retention_bytes = 2 * 1024});
    ASSERT_TRUE(removed.ok()) << removed.error().to_string();
    EXPECT_GT(log->offsets().log_start_offset, segs[1]);
    EXPECT_EQ(log->read(segs[0], 300).code(), ErrorCode::offset_out_of_range);

    // The gap no longer exists once its predecessor is gone; a restart agrees.
    log.reset();
    PartitionRecovery rec;
    log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_EQ(rec.gaps, 0U);
}

TEST_F(SegmentGapTest, AGapAtTheEndReadsAsEmptyAtTheHighWatermark) {
    fill(40);
    // As a repair leaves it when the last records were lost: an empty active
    // segment beyond the old end, declaring the gap.
    const std::uint64_t horizon = 170;
    {
        auto file =
            fs_.open(dir_.path() / segment_file_name(horizon), io::OpenMode::create_exclusive);
        ASSERT_TRUE(file.ok());
        ASSERT_TRUE((*file)
                        ->write_at(0, encode_segment_header(SegmentHeader{
                                          .base_offset = horizon, .flags = kSegmentFlagFollowsGap}))
                        .ok());
    }
    PartitionRecovery rec;
    auto log = open(&rec);
    ASSERT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
    EXPECT_EQ(log->offsets(), (PartitionOffsets{0, horizon, horizon}));
    for (const std::uint64_t at : {160U, 165U, 169U}) {
        const auto r = log->read(at, 300);
        ASSERT_TRUE(r.ok()) << at << ": " << r.error().to_string();
        EXPECT_TRUE(r->data.empty());
        EXPECT_EQ(r->next_offset, horizon) << "the next offset to read is the gap's end";
    }
    Bytes batch = make_numbered_batch(0, 2, "after", 5);
    const auto appended = log->append(batch, test::header_of(batch));
    ASSERT_TRUE(appended.ok());
    EXPECT_EQ(appended->base_offset, horizon);
    ASSERT_TRUE(log->sync().ok());
    const auto r = log->read(165, 300);
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(offsets_in(r->data), (std::vector<std::uint64_t>{170, 171}));
}

}  // namespace
}  // namespace rivet::storage
