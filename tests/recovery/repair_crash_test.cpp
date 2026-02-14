// Crash campaign over applying a partition repair (ADR 0006).
//
// For every mutating file-system operation the repair performs, simulate a
// process crash right before it and check that:
//
// * the half-repaired partition is never served: recovery either refuses it
//   (the original damage, or "an interrupted repair is pending") or finds it
//   completely repaired;
// * planning and applying again with a working file system finishes the job;
// * the result is byte-for-byte the result of an uninterrupted repair, in the
//   partition directory and in the quarantine directory.

#include <algorithm>
#include <filesystem>
#include <format>
#include <map>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "storage/partition_log.hpp"
#include "storage/repair.hpp"
#include "storage/repair_apply.hpp"
#include "support/fault_injection_file_system.hpp"
#include "unit/storage/repair_test_support.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using test::FaultInjectionFileSystem;
using test_repair::batches_of;
using test_repair::flip;
using test_repair::read_bytes;
using test_repair::write_bytes;

using Tree = std::map<std::string, Bytes>;

Tree tree_of(const fs::path& dir) {
    Tree out;
    if (!fs::exists(dir)) {
        return out;
    }
    for (const auto& entry : fs::recursive_directory_iterator(dir)) {
        if (entry.is_regular_file()) {
            out[fs::relative(entry.path(), dir).string()] = read_bytes(entry.path());
        }
    }
    return out;
}

void copy_tree(const fs::path& from, const fs::path& to) {
    fs::remove_all(to);
    fs::create_directories(to);
    fs::copy(from, to, fs::copy_options::recursive);
}

class RepairCrashTest : public test_repair::PartitionFixture {
  protected:
    // Damage that needs every kind of step: a damaged batch inside a sealed
    // segment (quarantine, create, truncate), a sealed segment whose first
    // batch is damaged (create, remove), junk after a header (in-place
    // replacement), a damaged header (rewrite), a missing segment (rewrite of
    // the next header) and mid-log corruption in the active segment.
    void damage() {
        const std::vector<std::uint64_t> segs = bases();
        ASSERT_GE(segs.size(), 8U);
        const auto b1 = batches_of(segment(segs[1]));
        flip(segment(segs[1]), b1[2].position + 50);
        flip(segment(segs[2]), batches_of(segment(segs[2]))[0].position + 20);
        {
            const Bytes data = read_bytes(segment(segs[3]));
            Bytes spliced(data.begin(), data.begin() + kSegmentHeaderSize);
            spliced.insert(spliced.end(), 24, std::byte{0xC3});
            spliced.insert(spliced.end(), data.begin() + kSegmentHeaderSize, data.end());
            write_bytes(segment(segs[3]), spliced);
        }
        flip(segment(segs[4]), 12);
        fs::remove(segment(segs[5]));
        fs::remove(dir_ / index_file_name(segs[5]));
        const std::uint64_t active = segs.back();
        const auto ba = batches_of(segment(active));
        ASSERT_GE(ba.size(), 3U) << "test setup: top_up_active(3) first";
        flip(segment(active), ba[1].position + 30);
    }

    Result<RepairOutcome> repair(io::FileSystem& fs, const fs::path& dir,
                                 const fs::path& quarantine) {
        RIVET_ASSIGN_OR_RETURN(const PartitionRepairPlan plan, plan_partition_repair(fs, dir));
        return apply_partition_repair(fs, dir, plan, quarantine);
    }

    // Opens a copy of `dir` (recovery may write) and reports what it serves.
    struct Served {
        PartitionState state = PartitionState::failed;
        std::string reason{};
        std::vector<std::uint64_t> offsets{};
    };
    Served serve_copy(const fs::path& dir) {
        const fs::path probe = root_.path() / "probe";
        copy_tree(dir, probe);
        PartitionRecovery rec;
        auto log = PartitionLog::open(fs_, probe, config_, clock_, rec);
        EXPECT_TRUE(log.ok());
        Served out{.state = (*log)->state(), .reason = (*log)->failure_reason()};
        if (out.state == PartitionState::healthy) {
            for (std::uint64_t at = (*log)->offsets().log_start_offset;;) {
                const auto r = (*log)->read(at, 4096);
                if (!r.ok() || r->data.empty()) {
                    break;
                }
                for (const std::uint64_t o : test::offsets_in(r->data)) {
                    if (o >= at) {
                        out.offsets.push_back(o);
                    }
                }
                at = r->next_offset;
            }
        }
        return out;
    }
};

TEST_F(RepairCrashTest, EveryInterruptionCanBeFinished) {
    fill(80);
    top_up_active(3);
    damage();
    const fs::path pristine = root_.path() / "pristine";
    copy_tree(dir_, pristine);

    // The uninterrupted repair, and how many mutations it makes.
    const fs::path ref_dir = root_.path() / "ref";
    const fs::path ref_quarantine = root_.path() / "ref-quarantine";
    copy_tree(pristine, ref_dir);
    std::uint64_t total = 0;
    {
        FaultInjectionFileSystem counter(fs_);
        const Result<RepairOutcome> done = repair(counter, ref_dir, ref_quarantine);
        ASSERT_TRUE(done.ok()) << done.error().to_string();
        total = counter.mutating_count();
    }
    const Tree ref_tree = tree_of(ref_dir);
    const Tree ref_q = tree_of(ref_quarantine);
    const Served ref_served = serve_copy(ref_dir);
    ASSERT_EQ(ref_served.state, PartitionState::healthy) << ref_served.reason;
    ASSERT_GT(total, 20U) << "the scenario should exercise many steps";

    const fs::path work = root_.path() / "work";
    const fs::path quarantine = root_.path() / "quarantine";
    std::size_t refused_pending = 0;
    std::size_t refused_damaged = 0;
    for (std::uint64_t n = 0; n < total; ++n) {
        SCOPED_TRACE(std::format("crash after {} of {} repair mutations", n, total));
        copy_tree(pristine, work);
        fs::remove_all(quarantine);
        {
            FaultInjectionFileSystem faulty(fs_);
            faulty.crash_after(n);
            EXPECT_FALSE(repair(faulty, work, quarantine).ok());
        }

        const Served served = serve_copy(work);
        if (served.state == PartitionState::healthy) {
            EXPECT_EQ(served.offsets, ref_served.offsets) << "served, so it must be complete";
        } else if (served.reason.find("an interrupted repair is pending") != std::string::npos) {
            ++refused_pending;
        } else {
            ++refused_damaged;  // crashed before the intent was in place
        }

        // Finish with a working file system. The quarantine directory is
        // recorded in the intent; pass it anyway, as an operator would.
        const Result<PartitionRepairPlan> plan = plan_partition_repair(fs_, work);
        ASSERT_TRUE(plan.ok()) << plan.error().to_string();
        ASSERT_TRUE(plan->unrepairable.empty()) << plan->unrepairable.front();
        if (plan->needed()) {
            const Result<RepairOutcome> done = apply_partition_repair(fs_, work, *plan, quarantine);
            ASSERT_TRUE(done.ok()) << done.error().to_string();
        }
        // Leftover temporary files are the only allowed difference before
        // startup, which removes them.
        Tree work_tree = tree_of(work);
        std::erase_if(work_tree, [](const auto& kv) { return kv.first.ends_with(".tmp"); });
        EXPECT_EQ(work_tree, ref_tree);
        Tree q_tree = tree_of(quarantine);
        std::erase_if(q_tree, [](const auto& kv) { return kv.first.ends_with(".tmp"); });
        EXPECT_EQ(q_tree, ref_q);
    }
    EXPECT_GT(refused_pending, 0U);
    EXPECT_GT(refused_damaged, 0U);
}

TEST_F(RepairCrashTest, FullQuarantineDeviceStopsBeforeAnyDestructiveStep) {
    fill(80);
    top_up_active(3);
    damage();
    const fs::path quarantine = root_.path() / "quarantine";
    const Tree before = tree_of(dir_);

    FaultInjectionFileSystem faulty(fs_);
    faulty.add_rule(test::FaultRule{.op = test::FsOp::write_at,
                                    .path_contains = quarantine.string(),
                                    .nth = 2,
                                    .code = ErrorCode::no_space});
    const Result<RepairOutcome> failed = repair(faulty, dir_, quarantine);
    ASSERT_FALSE(failed.ok());
    EXPECT_EQ(failed.code(), ErrorCode::no_space) << failed.error().to_string();

    // Only the intent was added; every segment is as it was.
    Tree after = tree_of(dir_);
    ASSERT_TRUE(after.contains(std::string(kRepairIntentName)));
    after.erase(std::string(kRepairIntentName));
    EXPECT_EQ(after, before);

    // Space is back: the recorded repair finishes.
    const Result<PartitionRepairPlan> plan = plan_partition_repair(fs_, dir_);
    ASSERT_TRUE(plan.ok());
    ASSERT_TRUE(plan->interrupted);
    const Result<RepairOutcome> done = apply_partition_repair(fs_, dir_, *plan, {});
    ASSERT_TRUE(done.ok()) << done.error().to_string();
    EXPECT_GT(done->steps_already_done, 0U) << "the first quarantine copy survived";
    EXPECT_EQ(open()->state(), PartitionState::healthy);
}

}  // namespace
}  // namespace rivet::storage
