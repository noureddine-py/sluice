// Applying repair plans (ADR 0006): for each kind of damage, the repaired
// partition opens healthy, holds every valid record at its original offset,
// skips exactly the planned gaps, never reuses an offset, and the removed
// bytes are preserved in the quarantine directory.

#include "storage/repair_apply.hpp"

#include <algorithm>
#include <filesystem>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "storage/repair.hpp"
#include "unit/storage/repair_test_support.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using test_repair::batches_of;
using test_repair::flip;
using test_repair::read_bytes;
using test_repair::write_bytes;

TEST(RepairIntentCodec, RoundTrips) {
    const RepairIntent intent{
        .quarantine = "/var/tmp/rivet-quarantine/7/0",
        .steps = {RepairStep{.action = RepairAction::quarantine,
                             .source = 81,
                             .target = 81,
                             .bytes = {32, 291},
                             .crc = 0xDEADBEEF},
                  RepairStep{.action = RepairAction::create_segment,
                             .source = 81,
                             .target = 93,
                             .bytes = {291, 1020},
                             .header = SegmentHeader{.base_offset = 93,
                                                     .created_ms = 1'763'208'000'000,
                                                     .flags = kSegmentFlagFollowsGap},
                             .crc = 7},
                  RepairStep{.action = RepairAction::remove_index, .target = 81}}};
    const Bytes encoded = encode_repair_intent(intent);
    const Result<RepairIntent> decoded = decode_repair_intent(encoded);
    ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
    EXPECT_EQ(*decoded, intent);
}

TEST(RepairIntentCodec, RejectsEveryDamagedByte) {
    const RepairIntent intent{
        .quarantine = "/q",
        .steps = {RepairStep{.action = RepairAction::truncate, .target = 5, .bytes = {0, 99}}}};
    const Bytes encoded = encode_repair_intent(intent);
    for (std::size_t i = 0; i < encoded.size(); ++i) {
        Bytes damaged = encoded;
        damaged[i] ^= std::byte{0x01};
        EXPECT_FALSE(decode_repair_intent(damaged).ok()) << "flipped byte " << i;
    }
    for (std::size_t n = 0; n < encoded.size(); ++n) {
        EXPECT_FALSE(decode_repair_intent(ByteSpan(encoded).first(n)).ok()) << "length " << n;
    }
}

class RepairApplyTest : public test_repair::PartitionFixture {
  protected:
    fs::path quarantine_ = root_.path() / "quarantine" / "1" / "0";
    std::map<std::string, Bytes> original_;

    // Remembers every file before the repair, to check what was quarantined.
    void snapshot() {
        original_.clear();
        for (const auto& entry : fs::directory_iterator(dir_)) {
            original_[entry.path().filename().string()] = read_bytes(entry.path());
        }
    }

    PartitionRepairPlan plan() {
        Result<PartitionRepairPlan> p = plan_partition_repair(fs_, dir_);
        EXPECT_TRUE(p.ok()) << p.error().to_string();
        return std::move(p).value();
    }

    // Applies the plan and checks everything a correct repair guarantees.
    // Returns the offsets the repaired partition serves.
    std::vector<std::uint64_t> repair_and_check() {
        snapshot();
        const PartitionRepairPlan p = plan();
        EXPECT_TRUE(p.unrepairable.empty()) << p.unrepairable.front();
        EXPECT_TRUE(p.needed());
        const Result<RepairOutcome> outcome = apply_partition_repair(fs_, dir_, p, quarantine_);
        EXPECT_TRUE(outcome.ok()) << outcome.error().to_string();
        EXPECT_EQ(outcome->steps_run, p.steps.size());
        EXPECT_EQ(outcome->steps_already_done, 0U);
        EXPECT_FALSE(fs::exists(dir_ / kRepairIntentName));

        // The removed bytes, exactly.
        for (const RepairStep& step : p.steps) {
            if (step.action != RepairAction::quarantine) {
                continue;
            }
            const Bytes& source = original_.at(segment_file_name(step.source));
            const Bytes kept = read_bytes(quarantine_file(quarantine_, step));
            EXPECT_TRUE(std::equal(kept.begin(), kept.end(),
                                   source.begin() + static_cast<std::ptrdiff_t>(step.bytes.begin),
                                   source.begin() + static_cast<std::ptrdiff_t>(step.bytes.end)))
                << describe(step);
            EXPECT_EQ(kept.size(), step.bytes.size());
        }

        // Nothing left to do.
        const PartitionRepairPlan again = plan();
        EXPECT_FALSE(again.needed()) << describe(again.steps.front());
        EXPECT_TRUE(again.unrepairable.empty());

        // Healthy, with the planned gaps and nothing else missing.
        PartitionRecovery rec;
        auto log = open(&rec);
        EXPECT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
        EXPECT_EQ(rec.gaps, p.gaps.size());
        std::vector<std::uint64_t> expected = range(p.log_start_after, p.log_end);
        for (const RepairGap& gap : p.gaps) {
            expected = without(expected, gap.begin, gap.end);
        }
        const std::vector<std::uint64_t> served = read_all(*log);
        EXPECT_EQ(served, expected);
        EXPECT_EQ(log->offsets().log_start_offset, p.log_start_after);
        EXPECT_EQ(log->offsets().high_watermark, p.log_end);

        // New records get new offsets.
        Bytes batch = test::make_numbered_batch(0, 1, "after", clock_.wall_time_ms());
        const auto appended = log->append(batch, test::header_of(batch));
        EXPECT_TRUE(appended.ok()) << appended.error().to_string();
        EXPECT_EQ(appended->base_offset, p.log_end);
        return served;
    }
};

TEST_F(RepairApplyTest, DamagedBatchInsideASealedSegment) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const auto batches = batches_of(segment(victim));
    flip(segment(victim), batches[1].position + batches[1].length - 1);

    const std::vector<std::uint64_t> served = repair_and_check();
    EXPECT_EQ(served, without(range(0, 120), batches[1].base_offset, batches[1].next_offset()));
}

TEST_F(RepairApplyTest, DamagedFirstBatchOfASealedSegment) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const auto batches = batches_of(segment(victim));
    flip(segment(victim), batches[0].position + 20);

    const std::vector<std::uint64_t> served = repair_and_check();
    EXPECT_EQ(served, without(range(0, 120), victim, batches[0].next_offset()));
    EXPECT_FALSE(fs::exists(segment(victim))) << "nothing valid was left in the original";
}

TEST_F(RepairApplyTest, DamageRunningToTheEndOfASealedSegment) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const auto batches = batches_of(segment(victim));
    flip(segment(victim), batches.back().position + 3);

    const std::vector<std::uint64_t> served = repair_and_check();
    EXPECT_EQ(served,
              without(range(0, 120), batches.back().base_offset, batches.back().next_offset()));
}

TEST_F(RepairApplyTest, DamagedHeaderLosesNothing) {
    fill(30);
    flip(segment(bases()[2]), 9);  // base offset field

    EXPECT_EQ(repair_and_check(), range(0, 120));
}

TEST_F(RepairApplyTest, MissingSegmentFile) {
    fill(30);
    const std::vector<std::uint64_t> segs = bases();
    fs::remove(segment(segs[1]));
    fs::remove(dir_ / index_file_name(segs[1]));

    EXPECT_EQ(repair_and_check(), without(range(0, 120), segs[1], segs[2]));
}

TEST_F(RepairApplyTest, MidLogCorruptionInTheActiveSegment) {
    fill(30);
    const std::uint64_t end = top_up_active(3);
    const std::uint64_t active = bases().back();
    const auto batches = batches_of(segment(active));
    ASSERT_GE(batches.size(), 3U);
    flip(segment(active), batches[1].position + 30);

    EXPECT_EQ(repair_and_check(),
              without(range(0, end), batches[1].base_offset, batches[1].next_offset()));
}

// The judgement apply and rivet-admin inspect share: every planned step is
// pending before the repair and done after it, and a step the files can no
// longer satisfy is blocked with its reason.
TEST_F(RepairApplyTest, StepStatusIsPendingBeforeApplyDoneAfterAndBlockedWhenImpossible) {
    fill(30);
    top_up_active(3);
    const std::uint64_t active = bases().back();
    const auto batches = batches_of(segment(active));
    ASSERT_GE(batches.size(), 3U);
    flip(segment(active), batches[1].position + 30);
    const PartitionRepairPlan p = plan();
    ASSERT_FALSE(p.steps.empty());
    for (const RepairStep& step : p.steps) {
        const auto status = repair_step_status(fs_, dir_, quarantine_, step);
        ASSERT_TRUE(status.ok()) << status.error().to_string();
        EXPECT_EQ(status->state, RepairStepState::pending) << describe(step);
    }

    const auto truncation = std::ranges::find(p.steps, RepairAction::truncate, &RepairStep::action);
    ASSERT_NE(truncation, p.steps.end()) << "mid-log damage in the active segment truncates it";
    {
        // A target already shorter than what the step keeps.
        const Bytes whole = read_bytes(segment(truncation->target));
        write_bytes(segment(truncation->target), ByteSpan(whole).first(truncation->bytes.end - 1));
        const auto blocked = repair_step_status(fs_, dir_, quarantine_, *truncation);
        ASSERT_TRUE(blocked.ok());
        EXPECT_EQ(blocked->state, RepairStepState::blocked);
        EXPECT_NE(blocked->detail.find("shorter than"), std::string::npos) << blocked->detail;
        write_bytes(segment(truncation->target), whole);
    }

    const Result<RepairOutcome> outcome = apply_partition_repair(fs_, dir_, p, quarantine_);
    ASSERT_TRUE(outcome.ok()) << outcome.error().to_string();
    for (const RepairStep& step : p.steps) {
        const auto status = repair_step_status(fs_, dir_, quarantine_, step);
        ASSERT_TRUE(status.ok()) << status.error().to_string();
        EXPECT_EQ(status->state, RepairStepState::done) << describe(step);
    }
    EXPECT_EQ(to_string(RepairStepState::blocked), "blocked");
}

TEST_F(RepairApplyTest, JunkBeforeTheFirstBatchReplacesTheFileInPlace) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const Bytes data = read_bytes(segment(victim));
    Bytes spliced(data.begin(), data.begin() + kSegmentHeaderSize);
    spliced.insert(spliced.end(), 16, std::byte{0xAB});
    spliced.insert(spliced.end(), data.begin() + kSegmentHeaderSize, data.end());
    write_bytes(segment(victim), spliced);
    fs::remove(dir_ / index_file_name(victim));

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(std::any_of(p.steps.begin(), p.steps.end(), [&](const RepairStep& s) {
        return s.action == RepairAction::create_segment && s.source == victim && s.target == victim;
    })) << "the first batch keeps its base offset, so the file is rewritten in place";
    EXPECT_EQ(repair_and_check(), range(0, 120)) << "only junk bytes were removed";
}

TEST_F(RepairApplyTest, DamageAtTheStartOfTheLog) {
    fill(30);
    const auto batches = batches_of(segment(0));
    flip(segment(0), batches[0].position + 40);

    EXPECT_EQ(repair_and_check(), range(batches[0].next_offset(), 120));
}

TEST_F(RepairApplyTest, DamageInSeveralSegmentsAtOnce) {
    fill(60);
    const std::vector<std::uint64_t> segs = bases();
    ASSERT_GE(segs.size(), 6U);
    const auto b1 = batches_of(segment(segs[1]));
    const auto b3 = batches_of(segment(segs[3]));
    flip(segment(segs[1]), b1[2].position + 50);
    flip(segment(segs[3]), 20);  // header only
    fs::remove(segment(segs[4]));
    fs::remove(dir_ / index_file_name(segs[4]));

    std::vector<std::uint64_t> expected =
        without(range(0, 240), b1[2].base_offset, b1[2].next_offset());
    expected = without(expected, segs[4], segs[5]);
    EXPECT_EQ(repair_and_check(), expected);
}

TEST_F(RepairApplyTest, PendingIntentKeepsThePartitionOffline) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const auto batches = batches_of(segment(victim));
    flip(segment(victim), batches[1].position + 30);
    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(io::write_file_atomically(
                    fs_, dir_ / kRepairIntentName,
                    encode_repair_intent(RepairIntent{.quarantine = quarantine_, .steps = p.steps}))
                    .ok());

    {
        auto log = open();
        EXPECT_EQ(log->state(), PartitionState::failed);
        EXPECT_NE(log->failure_reason().find("an interrupted repair is pending"), std::string::npos)
            << log->failure_reason();
    }
    // Planning reports the recorded steps instead of planning again.
    const PartitionRepairPlan pending = plan();
    EXPECT_TRUE(pending.interrupted);
    EXPECT_EQ(pending.steps, p.steps);
    EXPECT_EQ(pending.quarantine, quarantine_);

    // A different quarantine directory is refused; the recorded one finishes it.
    EXPECT_EQ(apply_partition_repair(fs_, dir_, pending, root_.path() / "elsewhere").code(),
              ErrorCode::invalid_argument);
    const Result<RepairOutcome> done = apply_partition_repair(fs_, dir_, pending, {});
    ASSERT_TRUE(done.ok()) << done.error().to_string();
    EXPECT_FALSE(fs::exists(dir_ / kRepairIntentName));
    EXPECT_EQ(open()->state(), PartitionState::healthy);
}

TEST_F(RepairApplyTest, DamagedIntentIsUnrepairable) {
    fill(10);
    write_bytes(dir_ / kRepairIntentName, as_bytes(std::string_view("not an intent")));
    const PartitionRepairPlan p = plan();
    EXPECT_FALSE(p.needed());
    ASSERT_EQ(p.unrepairable.size(), 1U);
    EXPECT_NE(p.unrepairable[0].find("unreadable"), std::string::npos) << p.unrepairable[0];
}

TEST_F(RepairApplyTest, FileChangedSincePlanningIsRefusedBeforeAnyChange) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    const auto batches = batches_of(segment(victim));
    flip(segment(victim), batches[1].position + 30);
    const PartitionRepairPlan p = plan();
    flip(segment(victim), batches[2].position + 30);  // more damage after planning
    snapshot();

    const Result<RepairOutcome> outcome = apply_partition_repair(fs_, dir_, p, quarantine_);
    ASSERT_FALSE(outcome.ok());
    EXPECT_EQ(outcome.code(), ErrorCode::corrupt_data);
    EXPECT_NE(outcome.error().message().find("changed since the repair was planned"),
              std::string::npos)
        << outcome.error().message();
    EXPECT_FALSE(fs::exists(dir_ / kRepairIntentName));
    EXPECT_FALSE(fs::exists(quarantine_));
    std::map<std::string, Bytes> after;
    for (const auto& entry : fs::directory_iterator(dir_)) {
        after[entry.path().filename().string()] = read_bytes(entry.path());
    }
    EXPECT_EQ(after, original_);
}

TEST_F(RepairApplyTest, UnrepairablePlanIsRefused) {
    fill(30);
    PartitionRepairPlan p = plan();
    p.unrepairable.emplace_back("example");
    p.steps.push_back(RepairStep{.action = RepairAction::remove_index, .target = 0});
    EXPECT_EQ(apply_partition_repair(fs_, dir_, p, quarantine_).code(),
              ErrorCode::invalid_argument);
}

TEST_F(RepairApplyTest, RelativeQuarantineIsRefused) {
    fill(30);
    const std::uint64_t victim = bases()[1];
    flip(segment(victim), batches_of(segment(victim))[1].position + 30);
    EXPECT_EQ(apply_partition_repair(fs_, dir_, plan(), "relative/dir").code(),
              ErrorCode::invalid_argument);
    EXPECT_FALSE(fs::exists(dir_ / kRepairIntentName));
}

// Recovery checkpoints (ADR 0007): startup refuses an active segment whose
// checkpointed prefix is damaged or missing, so repair must handle both, and
// keep the log from reusing offsets the checkpoint recorded as durable.
class RepairCheckpointTest : public RepairApplyTest {
  protected:
    // An active segment of at least three batches with a checkpoint at its end.
    // fsync mode: recovery syncs the active segment, so all of it is durable
    // (an os_buffered partition has no durable extent until its next sync).
    std::uint64_t checkpointed() {
        config_.durability = Durability::fsync;
        fill(30);
        const std::uint64_t end = top_up_active(3);
        auto log = open();
        EXPECT_TRUE(log->write_checkpoint({}).ok());
        EXPECT_TRUE(fs::exists(dir_ / checkpoint_file_name(bases().back())));
        return end;
    }
};

TEST_F(RepairCheckpointTest, DamageInsideTheCheckpointedPrefix) {
    const std::uint64_t end = checkpointed();
    const std::uint64_t active = bases().back();
    const auto batches = batches_of(segment(active));
    flip(segment(active), batches.back().position + batches.back().length - 2);
    EXPECT_EQ(open()->state(), PartitionState::failed) << "startup refuses it";

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.needed());
    EXPECT_EQ(p.log_end, end) << "the checkpointed offsets are not reused";
    const std::vector<std::uint64_t> served = repair_and_check();
    EXPECT_EQ(served, without(range(0, end), batches.back().base_offset, end));
    EXPECT_FALSE(fs::exists(dir_ / checkpoint_file_name(active)));
}

TEST_F(RepairCheckpointTest, SegmentShorterThanItsCheckpointedPrefix) {
    const std::uint64_t end = checkpointed();
    const std::uint64_t active = bases().back();
    const auto batches = batches_of(segment(active));
    fs::resize_file(segment(active), batches[1].position + 5);  // mid-batch
    EXPECT_EQ(open()->state(), PartitionState::failed);

    const PartitionRepairPlan p = plan();
    ASSERT_TRUE(p.needed());
    EXPECT_EQ(p.log_end, end);
    EXPECT_EQ(repair_and_check(), without(range(0, end), batches[1].base_offset, end));
}

TEST_F(RepairCheckpointTest, ACheckpointThatDisagreesWithTheSegmentIsRemoved) {
    checkpointed();
    const std::uint64_t active = bases().back();
    const fs::path ckp = dir_ / checkpoint_file_name(active);
    // Valid by itself, but its prefix ends one byte past a batch boundary.
    auto decoded = decode_recovery_checkpoint(read_bytes(ckp), active);
    ASSERT_TRUE(decoded.ok());
    ++decoded->durable_size;
    write_bytes(ckp, encode_recovery_checkpoint(*decoded));
    EXPECT_EQ(open()->state(), PartitionState::failed);

    const PartitionRepairPlan p = plan();
    ASSERT_EQ(p.steps.size(), 1U) << "only the checkpoint goes";
    EXPECT_EQ(p.steps[0].action, RepairAction::remove_index);
    EXPECT_TRUE(p.gaps.empty());
    snapshot();
    ASSERT_TRUE(apply_partition_repair(fs_, dir_, p, quarantine_).ok());
    EXPECT_FALSE(fs::exists(ckp));
    auto log = open();
    EXPECT_EQ(log->state(), PartitionState::healthy) << log->failure_reason();
}

}  // namespace
}  // namespace rivet::storage
