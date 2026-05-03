// rivet-admin info against data directories written by the real Broker:
// every version present is listed against the versions this build reads,
// a version from a newer release is named with its first file, and the
// report never depends on FORMAT being one this build reads.

#include "operations/info.hpp"

#include <algorithm>
#include <format>
#include <fstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "catalog/metadata_codec.hpp"
#include "cli/support/json_reader.hpp"
#include "operations/catalog_reader.hpp"
#include "operations/fixture.hpp"
#include "operations/log_reader.hpp"
#include "record/batch_builder.hpp"
#include "storage/segment.hpp"
#include "support/temp_dir.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using ::testing::HasSubstr;
using ::testing::IsEmpty;

class InfoTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";

    void SetUp() override { test::copy_template(root_); }

    InfoReport info(InfoOptions options = {}) {
        auto report = describe_data_directory(fs_, root_, options);
        EXPECT_TRUE(report.ok()) << report.error().to_string();
        return report.ok() ? std::move(report).value() : InfoReport{};
    }

    static const FormatVersions& row(const InfoReport& report, std::string_view structure) {
        static const FormatVersions missing{};
        const auto it =
            std::find_if(report.formats.begin(), report.formats.end(),
                         [&](const FormatVersions& f) { return f.structure == structure; });
        EXPECT_NE(it, report.formats.end()) << structure;
        return it != report.formats.end() ? *it : missing;
    }

    fs::path orders0() {
        std::vector<Finding> ignored;
        return test::partition_dir(
            root_, read_catalog(fs_, root_, ignored).value().state.find_topic("orders")->id, 0);
    }

    // Overwrites the little-endian u16 at `position` of `path`.
    static void write_u16(const fs::path& path, std::uint64_t position, std::uint16_t value) {
        std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(position));
        f.put(static_cast<char>(value & 0xFFU));
        f.put(static_cast<char>(value >> 8U));
    }
};

TEST_F(InfoTest, EveryVersionInTheTemplateIsOneThisBuildReads) {
    const InfoReport report = info();
    EXPECT_TRUE(report.compatible()) << render_text(report, "test");
    EXPECT_TRUE(report.locked);
    EXPECT_THAT(report.notes, IsEmpty());
    for (const char* structure :
         {"data directory (FORMAT)", "catalog snapshot", "segment", "record batch (metadata log)",
          "index", "recovery checkpoint", "metadata-log entry"}) {
        SCOPED_TRACE(structure);
        const FormatVersions& f = row(report, structure);
        ASSERT_FALSE(f.found.empty());
        for (const VersionsFound& v : f.found) {
            EXPECT_TRUE(f.readable_version(v.version)) << v.version;
            EXPECT_GT(v.count, 0U);
            EXPECT_FALSE(v.first_path.empty());
        }
    }
    EXPECT_THAT(row(report, "repair intent").found, IsEmpty());
    const FormatVersions& topic = row(report, "record batch (topic data)");
    EXPECT_FALSE(topic.scanned);
    EXPECT_THAT(topic.found, IsEmpty()) << "topic data is read only on request";

    const InfoReport scanned = info({.scan_batches = true});
    const FormatVersions& batches = row(scanned, "record batch (topic data)");
    EXPECT_TRUE(batches.scanned);
    ASSERT_EQ(batches.found.size(), 1U);
    EXPECT_EQ(batches.found[0].version, record::kBatchFormatVersion);
    EXPECT_GT(scanned.batches_read, report.batches_read);
}

TEST_F(InfoTest, AnotherFormatVersionIsReportedNotRefused) {
    std::ofstream(root_ / "FORMAT", std::ios::trunc) << "rivet-data-directory 2\n";
    const InfoReport report = info();
    EXPECT_FALSE(report.compatible());
    ASSERT_EQ(report.problems.size(), 1U);
    EXPECT_EQ(report.problems[0],
              "1 file of data directory (FORMAT) version 2 (first: FORMAT); this build reads 1");
    EXPECT_FALSE(row(report, "segment").found.empty()) << "the rest is still read";
}

TEST_F(InfoTest, NewerFileVersionsAreNamedWithTheirFirstFile) {
    const fs::path segment = test::segment_files(orders0()).front();
    write_u16(segment, 4, 2);
    const fs::path index = fs::path(segment).replace_extension(".idx");
    write_u16(index, 4, 7);
    const InfoReport report = info();
    EXPECT_FALSE(report.compatible());
    const std::string seg = fs::relative(segment, root_).generic_string();
    EXPECT_THAT(report.problems,
                ::testing::Contains(std::format(
                    "1 file of segment version 2 (first: {}); this build reads 1", seg)));
    EXPECT_THAT(report.problems,
                ::testing::Contains(HasSubstr("1 file of index version 7 (first: ")));
    EXPECT_THAT(render_text(report, "test"), HasSubstr("2 (1 file) UNREADABLE"));
}

TEST_F(InfoTest, ANewerBatchVersionInTopicDataIsFoundOnlyByAScan) {
    const fs::path segment = test::segment_files(orders0()).front();
    write_u16(segment, storage::kSegmentHeaderSize + 12, 3);  // the first batch's version
    EXPECT_TRUE(info().compatible()) << "headers alone do not show it";
    const InfoReport scanned = info({.scan_batches = true});
    EXPECT_FALSE(scanned.compatible());
    EXPECT_THAT(scanned.problems,
                ::testing::Contains(HasSubstr("1 batch of record batch (topic data) version 3")));
}

TEST_F(InfoTest, AnUnknownMetadataEntryTypeIsReported) {
    const fs::path log = root_ / "meta" / "log";
    std::vector<Finding> ignored;
    const auto scan = scan_partition(fs_, root_, "meta/log", {}, ignored, nullptr).value();
    const std::string value = std::string("\x63\x00", 2) + "from the future";
    record::BatchBuilder builder(format_limits());
    ASSERT_TRUE(builder.add({.value = as_bytes(value), .timestamp_ms = 1}).ok());
    const Bytes batch = builder.finish(scan.log_end_offset);
    std::ofstream out(test::segment_files(log).back(), std::ios::binary | std::ios::app);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): std::byte to char
    out.write(reinterpret_cast<const char*>(batch.data()),
              static_cast<std::streamsize>(batch.size()));
    out.close();
    const InfoReport report = info();
    EXPECT_FALSE(report.compatible());
    EXPECT_THAT(
        report.problems,
        ::testing::Contains(HasSubstr("1 entry of metadata-log entry type 99 (first: meta/log)")))
        << ::testing::PrintToString(report.problems);
}

TEST_F(InfoTest, AFileTooShortToHoldAVersionIsANoteNotAProblem) {
    fs::resize_file(test::segment_files(orders0()).front(), 3);
    const InfoReport report = info();
    EXPECT_TRUE(report.compatible());
    EXPECT_EQ(row(report, "segment").unreadable, 1U);
    ASSERT_EQ(report.notes.size(), 1U);
    EXPECT_THAT(report.notes[0], HasSubstr("1 file of segment could not be read"));
}

TEST_F(InfoTest, LockingAndMissingDirectories) {
    {
        const test::LockHolder rivetd(root_);
        EXPECT_EQ(describe_data_directory(fs_, root_, {}).code(), ErrorCode::unavailable);
        auto live = describe_data_directory(fs_, root_, {.take_lock = false});
        ASSERT_TRUE(live.ok());
        EXPECT_FALSE(live->locked);
    }
    EXPECT_EQ(describe_data_directory(fs_, tmp_ / "missing", {}).code(), ErrorCode::not_found);
    EXPECT_EQ(describe_data_directory(fs_, tmp_.path(), {}).code(), ErrorCode::not_found)
        << "a directory without FORMAT";
}

TEST_F(InfoTest, JsonListsEveryStructure) {
    const auto parsed = test::parse_json(render_json(info(), "9.9.9"));
    ASSERT_TRUE(parsed.has_value());
    const test::JsonValue& j = *parsed;
    EXPECT_EQ(j["tool"].text, "rivet-admin info");
    EXPECT_EQ(j["tool_version"].text, "9.9.9");
    EXPECT_TRUE(j["compatible"].boolean);
    ASSERT_EQ(j["formats"].items.size(), 9U);
    const test::JsonValue& segment = j["formats"].items[3];
    EXPECT_EQ(segment["structure"].text, "segment");
    EXPECT_EQ(segment["readable"].items[0].u64(), storage::kSegmentFormatVersion);
    EXPECT_TRUE(segment["found"].items[0]["readable"].boolean);
    EXPECT_GT(segment["found"].items[0]["count"].u64(), 0U);
}

}  // namespace
}  // namespace rivet::operations
