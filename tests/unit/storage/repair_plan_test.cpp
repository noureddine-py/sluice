// Repair planning (ADR 0006): what plan_partition_repair finds and proposes
// for each kind of damage. Planning must never change the directory.

#include <algorithm>
#include <filesystem>
#include <map>
#include <string>

#include <gtest/gtest.h>

#include "storage/repair.hpp"
#include "unit/storage/repair_test_support.hpp"

namespace rivet::storage {
namespace {

using test_repair::batches_of;
using test_repair::flip;
using test_repair::read_bytes;

class RepairPlanTest : public test_repair::PartitionFixture {
  protected:
    PartitionRepairPlan plan() {
        // Snapshot every file, plan, and check nothing changed.
        std::map<std::string, Bytes> before;
        for (const auto& entry : std::filesystem::directory_iterator(dir_)) {
            before[entry.path().filename().string()] = read_bytes(entry.path());
        }
        Result<PartitionRepairPlan> p = plan_partition_repair(fs_, dir_);
        EXPECT_TRUE(p.ok()) << p.error().to_string();
        std::map<std::string, Bytes> after;
        for (const auto& entry : std::filesystem::directory_iterator(dir_)) {
            after[entry.path().filename().string()] = read_bytes(entry.path());
        }
        EXPECT_EQ(before, after) << "planning must not change the partition directory";
        for (const RepairStep& step : p->steps) {
            EXPECT_FALSE(describe(step).empty());
        }
        return std::move(p).value();
    }

    static std::size_t count(const PartitionRepairPlan& p, RepairAction action) {
        return static_cast<std::size_t>(
            std::count_if(p.steps.begin(), p.steps.end(),
                          [&](const RepairStep& s) { return s.action == action; }));
    }
};

TEST_F(RepairPlanTest, HealthyPartitionNeedsNothing) {
    fill(30);
    const PartitionRepairPlan p = plan();
    EXPECT_FALSE(p.needed());
    EXPECT_TRUE(p.damage.empty());
    EXPECT_TRUE(p.gaps.empty());
    EXPECT_TRUE(p.unrepairable.empty());
    EXPECT_EQ(p.lost_offsets(), 0U);
    EXPECT_EQ(p.log_end, 120U);
}

TEST_F(RepairPlanTest, DamagedBatchInsideASealedSegmentIsCutOut) {
    fill(30);
    const std::vector<std::uint64_t> segs = bases();
    ASSERT_GE(segs.size(), 3U);
    const std::uint64_t victim = segs[1];
    const auto batches = batches_of(segment(victim));
    ASSERT_GE(batches.size(), 3U);
    const auto& bad = batches[1];
    flip(segment(victim), bad.position + bad.length - 1);

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    ASSERT_EQ(p.damage.size(), 1U);
    EXPECT_EQ(p.damage[0].segment, victim);
    EXPECT_EQ(p.damage[0].bytes, (ByteRange{bad.position, bad.end()}));
    ASSERT_EQ(p.gaps.size(), 1U);
    EXPECT_EQ(p.gaps[0].begin, bad.base_offset);
    EXPECT_EQ(p.gaps[0].end, bad.next_offset());
    EXPECT_EQ(p.lost_offsets(), 4U);
    EXPECT_EQ(p.log_start_after, 0U);
    EXPECT_EQ(p.log_end, 120U);

    // Quarantine first, then the batches after the damage become a segment
    // that declares the gap, then the original is cut at the damage.
    ASSERT_EQ(p.steps.size(), 4U);
    EXPECT_EQ(p.steps[0].action, RepairAction::quarantine);
    EXPECT_EQ(p.steps[0].bytes, p.damage[0].bytes);
    EXPECT_EQ(p.steps[1].action, RepairAction::create_segment);
    EXPECT_EQ(p.steps[1].source, victim);
    EXPECT_EQ(p.steps[1].target, batches[2].base_offset);
    EXPECT_EQ(p.steps[1].bytes, (ByteRange{batches[2].position, batches.back().end()}));
    EXPECT_TRUE(p.steps[1].header.follows_gap());
    EXPECT_EQ(p.steps[2].action, RepairAction::truncate);
    EXPECT_EQ(p.steps[2].target, victim);
    EXPECT_EQ(p.steps[2].bytes.end, bad.position);
    EXPECT_EQ(p.steps[3].action, RepairAction::remove_index);
}

TEST_F(RepairPlanTest, DamagedFirstBatchMovesTheRestToANewSegment) {
    fill(30);
    const std::vector<std::uint64_t> segs = bases();
    const std::uint64_t victim = segs[1];
    const auto batches = batches_of(segment(victim));
    flip(segment(victim), batches[0].position + 20);  // inside the batch header

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    ASSERT_EQ(p.gaps.size(), 1U);
    EXPECT_EQ(p.gaps[0].begin, victim);
    EXPECT_EQ(p.gaps[0].end, batches[1].base_offset);
    EXPECT_EQ(count(p, RepairAction::create_segment), 1U);
    EXPECT_EQ(count(p, RepairAction::remove_segment), 1U) << "nothing valid is left in it";
    EXPECT_EQ(count(p, RepairAction::truncate), 0U);
}

TEST_F(RepairPlanTest, DamageAtTheEndOfASealedSegmentDeclaresTheGapOnTheNext) {
    fill(30);
    const std::vector<std::uint64_t> segs = bases();
    const std::uint64_t victim = segs[1];
    const auto batches = batches_of(segment(victim));
    const auto& last = batches.back();
    flip(segment(victim), last.position + last.length / 2);

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    ASSERT_EQ(p.gaps.size(), 1U);
    EXPECT_EQ(p.gaps[0].begin, last.base_offset);
    EXPECT_EQ(p.gaps[0].end, segs[2]);
    EXPECT_EQ(count(p, RepairAction::truncate), 1U);
    ASSERT_EQ(count(p, RepairAction::rewrite_header), 1U);
    const auto rewrite = std::find_if(p.steps.begin(), p.steps.end(), [](const RepairStep& s) {
        return s.action == RepairAction::rewrite_header;
    });
    EXPECT_EQ(rewrite->target, segs[2]);
    EXPECT_TRUE(rewrite->header.follows_gap());
}

TEST_F(RepairPlanTest, DamagedHeaderWithIntactBatchesIsRewrittenWithoutLoss) {
    fill(30);
    const std::vector<std::uint64_t> segs = bases();
    flip(segment(segs[1]), 17);  // created_ms, covered by the header checksum

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    ASSERT_EQ(p.damage.size(), 1U);
    EXPECT_EQ(p.damage[0].bytes, (ByteRange{0, kSegmentHeaderSize}));
    EXPECT_TRUE(p.gaps.empty());
    EXPECT_EQ(p.lost_offsets(), 0U);
    EXPECT_EQ(count(p, RepairAction::quarantine), 1U);
    EXPECT_EQ(count(p, RepairAction::rewrite_header), 1U);
    EXPECT_EQ(p.steps.size(), 2U);
}

TEST_F(RepairPlanTest, MissingSegmentFileBecomesADeclaredGap) {
    fill(30);
    const std::vector<std::uint64_t> segs = bases();
    std::filesystem::remove(segment(segs[1]));
    std::filesystem::remove(dir_ / index_file_name(segs[1]));

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    EXPECT_TRUE(p.damage.empty());
    ASSERT_EQ(p.gaps.size(), 1U);
    EXPECT_EQ(p.gaps[0].begin, segs[1]);
    EXPECT_EQ(p.gaps[0].end, segs[2]);
    EXPECT_NE(p.gaps[0].reason.find("missing"), std::string::npos) << p.gaps[0].reason;
    ASSERT_EQ(p.steps.size(), 1U);
    EXPECT_EQ(p.steps[0].action, RepairAction::rewrite_header);
    EXPECT_EQ(p.steps[0].target, segs[2]);
}

TEST_F(RepairPlanTest, MidLogCorruptionInTheActiveSegment) {
    fill(30);
    const std::uint64_t end = top_up_active(3);
    const std::uint64_t active = bases().back();
    const auto batches = batches_of(segment(active));
    ASSERT_GE(batches.size(), 3U) << "test setup: the active segment needs three batches";
    flip(segment(active), batches[1].position + 30);

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    ASSERT_EQ(p.gaps.size(), 1U);
    EXPECT_EQ(p.gaps[0].begin, batches[1].base_offset);
    EXPECT_EQ(p.gaps[0].end, batches[2].base_offset);
    EXPECT_EQ(p.log_end, end);
}

TEST_F(RepairPlanTest, TornTailIsLeftToStartup) {
    fill(30);
    const std::uint64_t active = bases().back();
    const auto batches = batches_of(segment(active));
    std::filesystem::resize_file(segment(active), batches.back().position + 10);

    const PartitionRepairPlan p = plan();
    EXPECT_FALSE(p.needed());
    EXPECT_TRUE(p.unrepairable.empty());
    ASSERT_FALSE(p.notes.empty());
    EXPECT_NE(p.notes.front().find("torn tail"), std::string::npos) << p.notes.front();
}

TEST_F(RepairPlanTest, DamageAtTheStartOfTheLogMovesTheLogStart) {
    fill(30);
    const auto batches = batches_of(segment(0));
    flip(segment(0), batches[0].position + batches[0].length - 2);

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    EXPECT_TRUE(p.gaps.empty()) << "nothing precedes the damage, so there is no gap";
    EXPECT_EQ(p.log_start_before, 0U);
    EXPECT_EQ(p.log_start_after, batches[1].base_offset);
    EXPECT_EQ(p.lost_offsets(), 4U);
}

TEST_F(RepairPlanTest, UnknownHeaderFlagsAreNotRepaired) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    {
        auto file = fs_.open(segment(victim), io::OpenMode::read_write);
        ASSERT_TRUE(file.ok());
        ASSERT_TRUE((*file)
                        ->write_at(0, encode_segment_header(
                                          SegmentHeader{.base_offset = victim, .flags = 0x0008}))
                        .ok());
    }
    const PartitionRepairPlan p = plan();
    EXPECT_FALSE(p.needed());
    ASSERT_EQ(p.unrepairable.size(), 1U);
    EXPECT_NE(p.unrepairable[0].find("newer server"), std::string::npos) << p.unrepairable[0];
}

TEST_F(RepairPlanTest, SeveralDamagedRangesInOneSegment) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const auto batches = batches_of(segment(victim));
    ASSERT_GE(batches.size(), 5U);
    flip(segment(victim), batches[1].position + 40);
    flip(segment(victim), batches[3].position + 40);

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
    EXPECT_EQ(p.damage.size(), 2U);
    EXPECT_EQ(p.gaps.size(), 2U);
    EXPECT_EQ(count(p, RepairAction::create_segment), 2U);
    EXPECT_EQ(p.lost_offsets(), 8U);
}

}  // namespace
}  // namespace rivet::storage
