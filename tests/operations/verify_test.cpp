#include "operations/verify.hpp"

#include <algorithm>
#include <format>
#include <fstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "catalog/metadata_codec.hpp"
#include "operations/fixture.hpp"
#include "operations/log_reader.hpp"
#include "record/batch_builder.hpp"
#include "record/batch_format.hpp"
#include "storage/offset_index.hpp"
#include "storage/partition_log.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair.hpp"
#include "storage/segment.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using ::testing::HasSubstr;

void flip_byte(const fs::path& file, std::uint64_t position) {
    std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
    f.seekg(static_cast<std::streamoff>(position));
    char c = 0;
    f.get(c);
    f.seekp(static_cast<std::streamoff>(position));
    f.put(static_cast<char>(c ^ 0x5A));
}

void append_bytes(const fs::path& file, std::string_view bytes) {
    std::ofstream f(file, std::ios::binary | std::ios::app);
    f.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

class VerifyTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";

    void SetUp() override { test::copy_template(root_); }

    VerifyReport verify(bool take_lock = true) {
        auto report = verify_data_directory(fs_, root_, {.take_lock = take_lock});
        EXPECT_TRUE(report.ok()) << report.error().to_string();
        return report.ok() ? std::move(report).value() : VerifyReport{};
    }

    std::uint64_t topic_id(const std::string& name) {
        std::vector<Finding> ignored;
        const auto view = read_catalog(fs_, root_, ignored).value();
        return view.state.find_topic(name)->id;
    }

    fs::path orders0() { return test::partition_dir(root_, topic_id("orders"), 0); }

    // Positions of the batches in a segment, read without modifying it.
    std::vector<std::uint64_t> batch_positions(const fs::path& segment) {
        const auto scan = scan_segment(fs_, segment, test::segment_base(segment), nullptr);
        EXPECT_TRUE(scan.ok());
        std::vector<std::uint64_t> out;
        for (const auto& b :
             scan.ok() ? scan->batch_starts : std::vector<SegmentScan::BatchStart>{}) {
            out.push_back(b.position);
        }
        return out;
    }

    static const Finding* find(const VerifyReport& report, std::string_view text) {
        for (const Finding& f : report.findings) {
            if (f.message.find(text) != std::string::npos) {
                return &f;
            }
        }
        return nullptr;
    }
};

TEST_F(VerifyTest, AHealthyDirectoryIsClean) {
    const VerifyReport report = verify();
    EXPECT_TRUE(report.clean()) << render_text(report);
    EXPECT_TRUE(report.locked);
    EXPECT_TRUE(report.catalog_usable);
    EXPECT_TRUE(report.snapshot_present);
    EXPECT_GT(report.metadata_log_start, 0U) << "the fixture compacted the metadata log";
    EXPECT_EQ(report.topics, 4U);
    ASSERT_EQ(report.partitions.size(), 5U);
    for (const PartitionSummary& p : report.partitions) {
        EXPECT_TRUE(p.recovers);
        EXPECT_EQ(p.records, p.log_end_offset - p.log_start_offset)
            << p.topic << "/" << p.partition;
    }
    const auto logs = std::find_if(report.partitions.begin(), report.partitions.end(),
                                   [](const PartitionSummary& p) { return p.topic == "logs"; });
    ASSERT_NE(logs, report.partitions.end());
    EXPECT_GT(logs->log_start_offset, 0U) << "retention removed segments";
    EXPECT_GT(report.partitions.front().segments, 3U) << "orders/0 has sealed segments";
}

TEST_F(VerifyTest, VerifyNeverModifiesTheDirectory) {
    append_bytes(test::segment_files(orders0()).back(), "torn tail bytes");
    fs::remove(test::segment_files(orders0()).front().replace_extension(".idx"));
    const auto before = test::snapshot_tree(root_);
    const VerifyReport report = verify();
    EXPECT_FALSE(report.clean());
    EXPECT_EQ(test::snapshot_tree(root_), before)
        << "verify must not truncate, rebuild or remove anything";
}

TEST_F(VerifyTest, DetectsMidLogCorruptionInTheActiveSegment) {
    const fs::path active = test::segment_files(orders0()).back();
    const auto positions = batch_positions(active);
    ASSERT_GE(positions.size(), 2U) << "the fixture leaves several batches in the active segment";
    flip_byte(active, positions[0] + 70);  // inside the first batch's records

    const VerifyReport report = verify();
    const Finding* f = find(report, "mid-log corruption");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_EQ(f->position, positions[0]);
    EXPECT_EQ(f->path, fs::relative(active, root_).generic_string());
    EXPECT_THAT(f->message, HasSubstr("valid batch follows at position"));
    EXPECT_FALSE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, DetectsDamageInASealedSegment) {
    const fs::path sealed = test::segment_files(orders0()).front();
    flip_byte(sealed, batch_positions(sealed)[0] + 70);
    const VerifyReport report = verify();
    const Finding* f = find(report, "sealed segment is damaged");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_FALSE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, ReportsATornTailThatStartupWouldTruncate) {
    append_bytes(test::segment_files(orders0()).back(), std::string(20, 'R'));
    const VerifyReport report = verify();
    const Finding* f = find(report, "torn tail");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::warning);
    EXPECT_THAT(f->message, HasSubstr("truncates 20 bytes"));
    EXPECT_TRUE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, ReportsARejectedIndexAndAnIndexThatMisdirectsReads) {
    const auto segments = test::segment_files(orders0());
    fs::path rejected = segments[0];
    rejected.replace_extension(".idx");
    flip_byte(rejected, 40);  // an entry: the entries checksum fails

    // A second index with valid checksums whose entry points mid-batch.
    const std::uint64_t base = test::segment_base(segments[1]);
    const auto size = static_cast<std::uint32_t>(fs::file_size(segments[1]));
    storage::OffsetIndex wrong(base, storage::kDefaultIndexIntervalBytes);
    wrong.on_batch(base, 33, 100, 1'000);
    fs::path misdirecting = segments[1];
    misdirecting.replace_extension(".idx");
    const Bytes encoded = wrong.encode(size);
    std::ofstream(misdirecting, std::ios::binary | std::ios::trunc)
        .write(as_string_view(encoded).data(), static_cast<std::streamsize>(encoded.size()));

    const VerifyReport report = verify();
    const Finding* r = find(report, "index rejected");
    ASSERT_NE(r, nullptr) << render_text(report);
    EXPECT_EQ(r->severity, Severity::warning);
    EXPECT_EQ(r->path, fs::relative(rejected, root_).generic_string());
    const Finding* m = find(report, "disagrees with the log");
    ASSERT_NE(m, nullptr) << render_text(report);
    EXPECT_EQ(m->severity, Severity::warning) << "startup rebuilds it";
    EXPECT_THAT(m->message, HasSubstr("startup rebuilds it"));
    EXPECT_EQ(m->path, fs::relative(misdirecting, root_).generic_string());
    EXPECT_TRUE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, ChecksCompressedBatchesInFull) {
    const fs::path zipped = test::partition_dir(root_, topic_id("zipped"), 0);
    const fs::path first = test::segment_files(zipped).front();
    // The fixture really wrote zstd batches.
    const auto scan = scan_segment(fs_, first, test::segment_base(first), nullptr);
    ASSERT_TRUE(scan.ok());
    ASSERT_FALSE(scan->batch_starts.empty());
    {
        std::ifstream in(first, std::ios::binary);
        std::string head(record::kBatchHeaderSize, '\0');
        in.seekg(static_cast<std::streamoff>(scan->batch_starts.front().position));
        in.read(head.data(), static_cast<std::streamsize>(head.size()));
        const auto header = record::decode_batch_header(
            as_bytes(head), record::BatchLimits::kMaxBatchBytesCap, ErrorCode::corrupt_data);
        ASSERT_TRUE(header.ok());
        EXPECT_EQ(header->compression(), record::Compression::zstd);
    }
    const VerifyReport clean = verify();
    EXPECT_TRUE(clean.clean()) << render_text(clean);

    flip_byte(first, scan->batch_starts.front().position + record::kBatchHeaderSize + 8);
    const VerifyReport damaged = verify();
    const Finding* f = find(damaged, "sealed segment is damaged");
    ASSERT_NE(f, nullptr) << render_text(damaged);
    EXPECT_EQ(f->path, fs::relative(first, root_).generic_string());
}

TEST_F(VerifyTest, ReadOnlyToolsShareTheLockAndKeepRivetdOut) {
    auto shared = fs_.lock_shared(root_ / "LOCK");
    ASSERT_TRUE(shared.ok()) << shared.error().to_string();
    EXPECT_TRUE(verify().clean()) << "a second shared holder is admitted";
    EXPECT_EQ(fs_.lock_exclusive(root_ / "LOCK").code(), ErrorCode::unavailable)
        << "rivetd cannot start while a tool reads";
}

TEST_F(VerifyTest, ADirectoryNoServerHasOpenedHasNothingToLock) {
    fs::remove(root_ / "LOCK");
    const VerifyReport report = verify();
    EXPECT_TRUE(report.clean()) << render_text(report);
    EXPECT_FALSE(report.locked);
    EXPECT_THAT(report.notes, ::testing::Contains(HasSubstr("LOCK does not exist")));
    EXPECT_FALSE(fs::exists(root_ / "LOCK")) << "verify never creates LOCK";
}

TEST_F(VerifyTest, DetectsAMissingSegment) {
    const auto segments = test::segment_files(orders0());
    ASSERT_GE(segments.size(), 3U);
    fs::remove(segments[1]);
    fs::path idx = segments[1];
    fs::remove(idx.replace_extension(".idx"));
    const VerifyReport report = verify();
    const Finding* f = find(report, "previous one ends at");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_FALSE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, DetectsAMetadataEntryOfAnUnknownType) {
    std::vector<Finding> ignored;
    const auto view = read_catalog(fs_, root_, ignored).value();
    const std::uint64_t next = view.metadata_log.log_end_offset;
    // u16 type 999 followed by arbitrary bytes, as a newer server might write.
    record::BatchBuilder builder{record::BatchLimits{}};
    const Bytes value{std::byte{0xE7}, std::byte{0x03}, std::byte{1}, std::byte{2}};
    ASSERT_TRUE(builder.add({.value = value, .timestamp_ms = 1}).ok());
    const Bytes batch = builder.finish(next);
    const auto segments = test::segment_files(root_ / "meta" / "log");
    append_bytes(segments.back(), as_string_view(batch));

    const VerifyReport report = verify();
    EXPECT_FALSE(report.catalog_usable);
    const Finding* f = find(report, std::format("metadata log offset {}", next));
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_THAT(f->message, HasSubstr("newer server"));
}

TEST_F(VerifyTest, ReportsOrphansLeftoversAndUnknownFiles) {
    fs::create_directories(root_ / "topics" / "999" / "0");
    fs::create_directories(root_ / "trash" / "5");
    std::ofstream(orders0() / "notes.txt") << "x";
    std::ofstream(orders0() / "00000000000000000000.log.deleted") << "x";
    std::ofstream(root_ / "stray") << "x";
    const VerifyReport report = verify();
    for (const std::string_view text : {"unknown to the catalog", "removal in progress",
                                        "unknown file", "leftover of an", "unknown entry"}) {
        const Finding* f = find(report, text);
        ASSERT_NE(f, nullptr) << text << "\n" << render_text(report);
        EXPECT_EQ(f->severity, Severity::warning) << text;
    }
}

TEST_F(VerifyTest, RefusesWhileTheDirectoryIsLockedUnlessToldNotToLock) {
    const test::LockHolder holder(root_);
    const auto refused = verify_data_directory(fs_, root_, {});
    ASSERT_FALSE(refused.ok());
    EXPECT_EQ(refused.code(), ErrorCode::unavailable);
    EXPECT_THAT(refused.error().message(), HasSubstr("pid " + std::to_string(holder.pid())));
    EXPECT_THAT(refused.error().message(), HasSubstr("stop rivetd"));

    const VerifyReport live = verify(/*take_lock=*/false);
    EXPECT_TRUE(live.clean()) << render_text(live);
    EXPECT_FALSE(live.locked);
    EXPECT_THAT(live.notes, ::testing::Contains(HasSubstr("--no-lock")));
}

TEST_F(VerifyTest, RefusesWhatIsNotASupportedDataDirectory) {
    test::TempDir empty("rivet-ops");
    EXPECT_EQ(verify_data_directory(fs_, empty.path(), {}).code(), ErrorCode::not_found);
    EXPECT_FALSE(fs::exists(empty / "LOCK")) << "a foreign directory is left untouched";
    std::ofstream(root_ / "FORMAT", std::ios::trunc) << "rivet-data-directory 2\n";
    EXPECT_EQ(verify_data_directory(fs_, root_, {}).code(), ErrorCode::unsupported_format);
}

TEST_F(VerifyTest, JsonReportNamesEveryFinding) {
    append_bytes(test::segment_files(orders0()).back(), std::string(20, 'R'));
    const std::string json = render_json(verify());
    EXPECT_THAT(json, HasSubstr("\"schema_version\":1"));
    EXPECT_THAT(json, HasSubstr("\"clean\":false"));
    EXPECT_THAT(json, HasSubstr("\"summary\":{\"errors\":0,\"warnings\":1}"));
    EXPECT_THAT(json, HasSubstr("\"severity\":\"warning\""));
    EXPECT_THAT(json, HasSubstr("\"recovers\":true"));
    EXPECT_EQ(json.back(), '\n');
}

// Regression test for a defect this suite found (fixed by Hassan: a stored
// index that disagrees with the log is discarded and rebuilt). Delivery
// contract section 8: "Derived
// indexes are rebuilt whenever they disagree with the log." Segment::
// open_sealed trusts an index whose checksums pass and starts its
// verification scan at the last entry; if that entry does not point at a
// batch boundary, the intact segment is reported as damaged and the
// partition starts failed instead of the index being rebuilt.
TEST_F(VerifyTest, StartupRebuildsAnIndexThatDisagreesWithTheLog) {
    const auto segments = test::segment_files(orders0());
    const std::uint64_t base = test::segment_base(segments[0]);
    const auto size = static_cast<std::uint32_t>(fs::file_size(segments[0]));
    storage::OffsetIndex wrong(base, storage::kDefaultIndexIntervalBytes);
    wrong.on_batch(base, 33, 100, 1'000);  // checksummed, but not a batch boundary
    fs::path idx = segments[0];
    idx.replace_extension(".idx");
    const Bytes encoded = wrong.encode(size);
    std::ofstream(idx, std::ios::binary | std::ios::trunc)
        .write(as_string_view(encoded).data(), static_cast<std::streamsize>(encoded.size()));

    test::ManualClock clock;
    storage::PartitionRecovery recovery;
    auto log =
        storage::PartitionLog::open(fs_, orders0(), storage::PartitionConfig{}, clock, recovery);
    ASSERT_TRUE(log.ok());
    EXPECT_EQ((*log)->state(), storage::PartitionState::healthy) << (*log)->failure_reason();
    EXPECT_EQ(recovery.indexes_rebuilt, 1U);
}

// Rewrites a segment's header flags, keeping the header valid.
void set_segment_flags(const fs::path& segment, std::uint16_t flags) {
    auto file = io::posix_file_system().open(segment, io::OpenMode::read_write);
    ASSERT_TRUE(file.ok()) << file.error().to_string();
    auto header = storage::read_segment_header(**file, test::segment_base(segment));
    ASSERT_TRUE(header.ok()) << header.error().to_string();
    header->flags = flags;
    ASSERT_TRUE((*file)->write_at(0, storage::encode_segment_header(*header)).ok());
}

TEST_F(VerifyTest, AcceptsAGapDeclaredByARepairAndNotesIt) {
    const auto segments = test::segment_files(orders0());
    ASSERT_GE(segments.size(), 3U);
    const std::uint64_t removed = test::segment_base(segments[1]);
    const std::uint64_t next = test::segment_base(segments[2]);
    fs::remove(segments[1]);
    fs::path idx = segments[1];
    fs::remove(idx.replace_extension(".idx"));
    set_segment_flags(segments[2], storage::kSegmentFlagFollowsGap);

    const VerifyReport report = verify();
    EXPECT_TRUE(report.clean()) << render_text(report);
    EXPECT_TRUE(report.partitions.front().recovers);
    const std::string expected = std::format("offsets [{}, {})", removed, next);
    EXPECT_TRUE(std::any_of(report.notes.begin(), report.notes.end(), [&](const std::string& n) {
        return n.find(expected) != std::string::npos
               && n.find("removed by a repair") != std::string::npos;
    })) << render_text(report);

    // The server agrees.
    storage::PartitionRecovery recovery;
    test::ManualClock clock;
    auto log = storage::PartitionLog::open(fs_, orders0(), {}, clock, recovery);
    ASSERT_TRUE(log.ok());
    EXPECT_EQ((*log)->state(), storage::PartitionState::healthy) << (*log)->failure_reason();
    EXPECT_EQ(recovery.gaps, 1U);
}

TEST_F(VerifyTest, AnUndeclaredGapNamesTheLikelyCause) {
    const auto segments = test::segment_files(orders0());
    fs::remove(segments[1]);
    const VerifyReport report = verify();
    const Finding* f = find(report, "does not declare a repair gap");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
}

TEST_F(VerifyTest, UnknownSegmentFlagsAreUnsupported) {
    const auto segments = test::segment_files(orders0());
    set_segment_flags(segments[1], 0x0100);
    const VerifyReport report = verify();
    const Finding* f = find(report, "unknown flags 0x0100");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_FALSE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, APendingRepairIsAnError) {
    std::ofstream(orders0() / std::string(storage::kRepairIntentName)) << "intent";
    const VerifyReport report = verify();
    const Finding* f = find(report, "an interrupted repair is pending");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_FALSE(report.partitions.front().recovers);
}

// Writes a recovery checkpoint for the active segment of `dir` the way the
// partition worker does (ADR 0007): fsync recovery makes it all durable.
void checkpoint_partition(const fs::path& dir, std::uint32_t index_interval_bytes = 4096) {
    test::ManualClock clock;
    storage::PartitionRecovery recovery;
    auto log = storage::PartitionLog::open(
        io::posix_file_system(), dir,
        {.segment_bytes = 1024, .index_interval_bytes = index_interval_bytes}, clock, recovery);
    ASSERT_TRUE(log.ok()) << log.error().to_string();
    ASSERT_TRUE((*log)->write_checkpoint({}).ok());
}

TEST_F(VerifyTest, AValidRecoveryCheckpointIsClean) {
    checkpoint_partition(orders0());
    const auto segments = test::segment_files(orders0());
    ASSERT_TRUE(
        fs::exists(orders0() / storage::checkpoint_file_name(test::segment_base(segments.back()))));
    const VerifyReport report = verify();
    EXPECT_TRUE(report.clean()) << render_text(report);
}

TEST_F(VerifyTest, DamageInsideTheCheckpointedPrefixIsAnError) {
    checkpoint_partition(orders0());
    const fs::path active = test::segment_files(orders0()).back();
    const std::vector<std::uint64_t> positions = batch_positions(active);
    ASSERT_FALSE(positions.empty());
    // The last batch: without the checkpoint this would be a torn tail.
    flip_byte(active, fs::file_size(active) - 2);
    const VerifyReport report = verify();
    const Finding* f = find(report, "inside the");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_THAT(f->message, HasSubstr("records as durable"));
    EXPECT_FALSE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, AStaleOrDamagedCheckpointIsAWarning) {
    checkpoint_partition(orders0());
    const auto segments = test::segment_files(orders0());
    const fs::path active_ckp =
        orders0() / storage::checkpoint_file_name(test::segment_base(segments.back()));
    fs::copy_file(active_ckp,
                  orders0() / storage::checkpoint_file_name(test::segment_base(segments[0])));
    flip_byte(active_ckp, 12);
    const VerifyReport report = verify();
    const Finding* stale = find(report, "not the active one");
    const Finding* invalid = find(report, "recovery checkpoint is invalid");
    ASSERT_NE(stale, nullptr) << render_text(report);
    ASSERT_NE(invalid, nullptr) << render_text(report);
    EXPECT_EQ(stale->severity, Severity::warning);
    EXPECT_EQ(invalid->severity, Severity::warning);
    EXPECT_TRUE(report.partitions.front().recovers);
}

TEST_F(VerifyTest, DamageBeforeTheLastCheckpointedBatchIsFoundOnRead) {
    // A small index interval: every batch of the active segment is indexed,
    // so startup resumes from its last batch.
    checkpoint_partition(orders0(), 64);
    const fs::path active = test::segment_files(orders0()).back();
    const std::vector<std::uint64_t> positions = batch_positions(active);
    ASSERT_GE(positions.size(), 2U);
    flip_byte(active, positions[0] + 70);
    const VerifyReport report = verify();
    const Finding* f = find(report, "startup does not scan it");
    ASSERT_NE(f, nullptr) << render_text(report);
    EXPECT_EQ(f->severity, Severity::error);
    EXPECT_TRUE(report.partitions.front().recovers) << "startup itself succeeds";

    // As the finding says: the partition opens, and the read finds it.
    test::ManualClock clock;
    storage::PartitionRecovery recovery;
    auto log =
        storage::PartitionLog::open(fs_, orders0(), {.segment_bytes = 1024}, clock, recovery);
    ASSERT_TRUE(log.ok());
    ASSERT_EQ((*log)->state(), storage::PartitionState::healthy);
    EXPECT_EQ((*log)->read(test::segment_base(active), 1U << 16U).code(), ErrorCode::corrupt_data);
    EXPECT_EQ((*log)->state(), storage::PartitionState::failed);
}

}  // namespace
}  // namespace rivet::operations
