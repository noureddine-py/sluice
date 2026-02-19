// rivet-admin repair against data directories written by the real Broker:
// planning changes nothing, applying repairs exactly the damaged records,
// and everything clients can observe apart from those records - topics,
// configurations, other partitions, committed consumer positions - is
// unchanged afterwards.

#include "operations/repair.hpp"

#include <algorithm>
#include <format>
#include <fstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "operations/fixture.hpp"
#include "operations/log_reader.hpp"
#include "operations/verify.hpp"
#include "support/batches.hpp"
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

class RepairTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";
    fs::path quarantine_ = tmp_ / "quarantine";

    void SetUp() override { test::copy_template(root_); }

    RepairReport run(const RepairOptions& options) {
        auto report = repair_data_directory(fs_, root_, options);
        EXPECT_TRUE(report.ok()) << report.error().to_string();
        return report.ok() ? std::move(report).value() : RepairReport{};
    }

    std::uint64_t topic_id(const std::string& name) {
        std::vector<Finding> ignored;
        return read_catalog(fs_, root_, ignored).value().state.find_topic(name)->id;
    }

    fs::path orders0() { return test::partition_dir(root_, topic_id("orders"), 0); }

    struct Batch {
        std::uint64_t position = 0;
        std::uint64_t base_offset = 0;
        std::uint64_t next_offset = 0;
    };
    // The batches of a sealed segment, read without modifying it.
    std::vector<Batch> batches(const fs::path& segment) {
        const auto scan = scan_segment(fs_, segment, test::segment_base(segment), nullptr);
        EXPECT_TRUE(scan.ok());
        std::vector<Batch> out;
        for (std::size_t i = 0; i < scan->batch_starts.size(); ++i) {
            const auto& b = scan->batch_starts[i];
            const std::uint64_t next = i + 1 < scan->batch_starts.size()
                                           ? scan->batch_starts[i + 1].base_offset
                                           : scan->next_offset;
            out.push_back(
                Batch{.position = b.position, .base_offset = b.base_offset, .next_offset = next});
        }
        return out;
    }
};

TEST_F(RepairTest, AHealthyDirectoryNeedsNothingAndIsNotTouched) {
    const auto before = test::snapshot_tree(root_);
    const RepairReport report = run({});
    EXPECT_TRUE(report.clean()) << render_text(report);
    EXPECT_GT(report.partitions_checked, 4U);
    EXPECT_EQ(report.needing_repair(), 0U);
    EXPECT_EQ(test::snapshot_tree(root_), before);
}

TEST_F(RepairTest, RepairKeepsEverythingButTheDamagedRecords) {
    const test::LogicalState expected_state =
        test::read_logical_state(test::template_data_directory());
    const auto segments = test::segment_files(orders0());
    ASSERT_GE(segments.size(), 3U);
    const std::vector<Batch> victim = batches(segments[1]);
    ASSERT_GE(victim.size(), 3U);
    const Batch& bad = victim[1];
    flip_byte(segments[1], bad.position + 70);

    // Plan: nothing changes yet.
    const auto damaged_tree = test::snapshot_tree(root_);
    const RepairReport plan = run({});
    EXPECT_FALSE(plan.clean());
    ASSERT_EQ(plan.needing_repair(), 1U) << render_text(plan);
    EXPECT_EQ(plan.lost_offsets(), bad.next_offset - bad.base_offset);
    EXPECT_EQ(test::snapshot_tree(root_), damaged_tree);
    const std::string text = render_text(plan);
    EXPECT_THAT(text, HasSubstr("plan only; nothing was changed"));
    EXPECT_THAT(text, HasSubstr(std::format("offsets [{}, {}) will not exist", bad.base_offset,
                                            bad.next_offset)));
    EXPECT_THAT(text, HasSubstr("rivet-admin repair --apply --quarantine DIR"));

    // Apply.
    const RepairReport applied = run({.apply = true, .quarantine = quarantine_});
    EXPECT_TRUE(applied.clean()) << render_text(applied);
    ASSERT_EQ(applied.partitions.size(), 1U);
    ASSERT_TRUE(applied.partitions[0].outcome.has_value());
    EXPECT_GT(applied.partitions[0].outcome->bytes_quarantined, 0U);
    EXPECT_FALSE(fs::is_empty(quarantine_ / std::to_string(topic_id("orders")) / "0"));

    // verify agrees and notes the gap; a second plan finds nothing to do.
    const auto verified = verify_data_directory(fs_, root_, {});
    ASSERT_TRUE(verified.ok());
    EXPECT_TRUE(verified->clean()) << render_text(*verified);
    EXPECT_TRUE(run({}).clean());

    // What clients see: the same topics, configurations, other partitions
    // and committed positions; orders/0 lacks exactly the damaged batch.
    const test::LogicalState state = test::read_logical_state(root_);
    EXPECT_EQ(state.topics, expected_state.topics);
    EXPECT_EQ(state.positions, expected_state.positions);
    for (const auto& [key, partition] : expected_state.partitions) {
        const auto& actual = state.partitions.at(key);
        if (key != std::make_pair(std::string("orders"), std::uint32_t{0})) {
            EXPECT_EQ(actual, partition) << key.first << "/" << key.second;
            continue;
        }
        EXPECT_EQ(actual.log_start_offset, partition.log_start_offset);
        EXPECT_EQ(actual.high_watermark, partition.high_watermark);
        std::vector<std::uint64_t> want = test::offsets_in(partition.batches);
        std::erase_if(want,
                      [&](std::uint64_t o) { return o >= bad.base_offset && o < bad.next_offset; });
        EXPECT_EQ(test::offsets_in(actual.batches), want);
    }
}

TEST_F(RepairTest, UnrepairableDamageIsReportedAndLeftAlone) {
    const auto segments = test::segment_files(orders0());
    {
        // A header from a newer server: not damage, so not repaired.
        auto file = fs_.open(segments[1], io::OpenMode::read_write);
        ASSERT_TRUE(file.ok());
        ASSERT_TRUE(
            (*file)
                ->write_at(0, storage::encode_segment_header(storage::SegmentHeader{
                                  .base_offset = test::segment_base(segments[1]), .flags = 0x40}))
                .ok());
    }
    const auto before = test::snapshot_tree(root_);
    const RepairReport report = run({.apply = true, .quarantine = quarantine_});
    EXPECT_FALSE(report.clean());
    EXPECT_EQ(report.unrepairable(), 1U);
    EXPECT_THAT(render_text(report), HasSubstr("cannot be repaired; restore it from a backup"));
    auto after = test::snapshot_tree(root_);
    after.erase("LOCK");  // apply takes the exclusive lock, which records its pid
    auto unlocked = before;
    unlocked.erase("LOCK");
    EXPECT_EQ(after, unlocked);
}

TEST_F(RepairTest, ApplyNeedsAQuarantineOutsideTheDataDirectory) {
    EXPECT_EQ(repair_data_directory(fs_, root_, {.apply = true}).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(repair_data_directory(fs_, root_, {.apply = true, .quarantine = root_ / "q"}).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(repair_data_directory(fs_, root_, {.apply = true, .quarantine = root_}).code(),
              ErrorCode::invalid_argument);
}

TEST_F(RepairTest, ApplyRefusesWhileTheServerHoldsTheDirectory) {
    const test::LockHolder rivetd(root_);
    const auto report =
        repair_data_directory(fs_, root_, {.apply = true, .quarantine = quarantine_});
    ASSERT_FALSE(report.ok());
    EXPECT_EQ(report.code(), ErrorCode::unavailable);
    EXPECT_THAT(report.error().message(), HasSubstr("stop rivetd"));
    // Planning is refused too: the shared lock excludes a running server.
    EXPECT_EQ(repair_data_directory(fs_, root_, {}).code(), ErrorCode::unavailable);
}

TEST_F(RepairTest, JsonReportDescribesThePlan) {
    const auto segments = test::segment_files(orders0());
    const std::vector<Batch> victim = batches(segments[1]);
    flip_byte(segments[1], victim[1].position + 70);
    const std::string json = render_json(run({}));
    EXPECT_THAT(json,
                ::testing::StartsWith("{\"schema_version\":1,\"tool\":\"rivet-admin repair\""));
    EXPECT_THAT(json, HasSubstr("\"applied\":false,\"quarantine\":null,\"clean\":false"));
    EXPECT_THAT(json, HasSubstr("\"needing_repair\":1"));
    EXPECT_THAT(json, HasSubstr("\"action\":\"quarantine\""));
    EXPECT_THAT(json, HasSubstr("\"action\":\"create_segment\""));
    EXPECT_THAT(json, HasSubstr("\"outcome\":null"));
}

}  // namespace
}  // namespace rivet::operations
