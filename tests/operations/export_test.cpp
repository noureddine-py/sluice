#include <fstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "operations/catalog_reader.hpp"
#include "operations/fixture.hpp"
#include "operations/json_writer.hpp"
#include "operations/record_export.hpp"
#include "storage/segment.hpp"
#include "support/temp_dir.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using ::testing::HasSubstr;
using ::testing::StartsWith;

class ExportTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";

    void SetUp() override { test::copy_template(root_); }

    Result<ExportSummary> run(const ExportRequest& request, std::vector<std::string>& lines) {
        return export_records(fs_, root_, request,
                              [&](std::string_view line) { lines.emplace_back(line); });
    }

    // The offset in an exported line.
    static std::uint64_t offset_of(const std::string& line) {
        const auto at = line.find("\"offset\":") + 9;
        return std::stoull(line.substr(at, line.find(',', at) - at));
    }

    std::uint64_t topic_id(const std::string& name) {
        std::vector<Finding> ignored;
        return read_catalog(fs_, root_, ignored).value().state.find_topic(name)->id;
    }
};

TEST_F(ExportTest, ExportsEveryRecordWithKeysAndHeadersInBase64) {
    std::vector<std::string> lines;
    const auto summary = run({.topic = "events"}, lines);
    ASSERT_TRUE(summary.ok()) << summary.error().to_string();
    EXPECT_TRUE(summary->findings.empty());
    ASSERT_EQ(lines.size(), 13U);
    EXPECT_EQ(summary->records, 13U);
    for (std::size_t i = 0; i < lines.size(); ++i) {
        EXPECT_EQ(offset_of(lines[i]), i);
    }
    EXPECT_THAT(lines[0], StartsWith("{\"topic\":\"events\",\"partition\":0,\"offset\":0,"));
    EXPECT_THAT(lines[0], HasSubstr("\"key\":null,\"value\":\""
                                    + base64_encode(as_bytes("e-0-")).substr(0, 4)));
    // The keyed record: key "user-7", value "keyed", headers trace=abc, empty="".
    EXPECT_THAT(lines[12], HasSubstr("\"key\":\"dXNlci03\",\"value\":\"a2V5ZWQ=\","
                                     "\"headers\":[{\"name\":\"dHJhY2U=\",\"value\":\"YWJj\"},"
                                     "{\"name\":\"ZW1wdHk=\",\"value\":\"\"}]}"));
}

TEST_F(ExportTest, DecompressesZstdBatches) {
    std::vector<std::string> lines;
    ASSERT_TRUE(run({.topic = "zipped"}, lines).ok());
    ASSERT_EQ(lines.size(), 48U);
    const std::string value = "z-5-" + std::string(40, 'x');
    EXPECT_THAT(lines[5], HasSubstr("\"value\":\"" + base64_encode(as_bytes(value)) + "\""));
}

TEST_F(ExportTest, SelectsAPartitionAndAnOffsetRange) {
    std::vector<std::string> lines;
    ASSERT_TRUE(
        run({.topic = "orders", .partition = 0, .from_offset = 5, .to_offset = 40}, lines).ok());
    ASSERT_EQ(lines.size(), 35U);
    EXPECT_EQ(offset_of(lines.front()), 5U);
    EXPECT_EQ(offset_of(lines.back()), 39U);

    lines.clear();
    ASSERT_TRUE(run({.topic = "orders"}, lines).ok());
    EXPECT_EQ(lines.size(), 90U + 20U) << "every partition, in index order";
    EXPECT_THAT(lines.back(), HasSubstr("\"partition\":1"));
}

TEST_F(ExportTest, StartsAtTheLogStartAfterRetention) {
    std::vector<std::string> lines;
    ASSERT_TRUE(run({.topic = "logs"}, lines).ok());
    ASSERT_FALSE(lines.empty());
    EXPECT_GT(offset_of(lines.front()), 0U);
    EXPECT_EQ(offset_of(lines.back()), 119U);
}

TEST_F(ExportTest, RejectsUnknownTopicsPartitionsAndEmptyRanges) {
    std::vector<std::string> lines;
    EXPECT_EQ(run({.topic = "nope"}, lines).code(), ErrorCode::not_found);
    EXPECT_EQ(run({.topic = "orders", .partition = 2}, lines).code(), ErrorCode::not_found);
    EXPECT_EQ(run({.topic = "orders", .from_offset = 5, .to_offset = 5}, lines).code(),
              ErrorCode::invalid_argument);
    EXPECT_TRUE(lines.empty());
}

TEST_F(ExportTest, StopsAtDamageAndSaysSo) {
    const fs::path dir = test::partition_dir(root_, topic_id("orders"), 0);
    const fs::path sealed = test::segment_files(dir)[1];
    {
        std::fstream f(sealed, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(32 + 70);
        f.put('\x7F');
    }
    std::vector<std::string> lines;
    const auto summary = run({.topic = "orders", .partition = 0}, lines);
    ASSERT_TRUE(summary.ok());
    ASSERT_EQ(summary->findings.size(), 1U);
    EXPECT_THAT(summary->findings[0].message, HasSubstr("sealed segment is damaged"));
    const std::uint64_t base = test::segment_base(sealed);
    ASSERT_FALSE(lines.empty());
    EXPECT_EQ(offset_of(lines.back()) + 1, base) << "records before the damage are exported";
}

TEST_F(ExportTest, ExportModifiesNothing) {
    const auto before = test::snapshot_tree(root_);
    std::vector<std::string> lines;
    ASSERT_TRUE(run({.topic = "orders"}, lines).ok());
    EXPECT_EQ(test::snapshot_tree(root_), before);
}

}  // namespace
}  // namespace rivet::operations
