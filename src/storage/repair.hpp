#pragma once

// Explicit repair of a damaged partition log (ADR 0006).
//
// Recovery never discards data in the middle of a log on its own: mid-log
// corruption, a damaged sealed segment or a missing segment file fails the
// partition. Repair is the operator's explicit, destructive alternative to
// restoring a backup. It gives up exactly the damaged byte ranges, keeps
// every valid batch at its original offset, and declares the offsets that
// were lost as a gap (storage-format.md, "Offset gaps") so they are never
// assigned again.
//
// Planning reads the partition directory and changes nothing. A plan is a
// list of idempotent steps; applying it (repair_apply.hpp) first records the
// steps in a REPAIR intent file so an interrupted repair can be finished.
//
// What repair leaves to startup, which already handles it safely: torn
// tails of the active segment, derived indexes, leftover *.tmp and
// *.deleted files, and an active segment whose creation was interrupted.

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"
#include "storage/segment_format.hpp"

namespace rivet::storage {

// The intent file an interrupted repair leaves in the partition directory.
inline constexpr std::string_view kRepairIntentName = "REPAIR";

struct ByteRange {
    std::uint64_t begin = 0;
    std::uint64_t end = 0;

    [[nodiscard]] std::uint64_t size() const noexcept { return end - begin; }

    friend bool operator==(const ByteRange&, const ByteRange&) = default;
};

// A byte range of one segment that does not hold valid batches in sequence.
struct RepairDamage {
    std::uint64_t segment = 0;  // base offset in the segment's file name
    ByteRange bytes{};
    std::string reason;

    friend bool operator==(const RepairDamage&, const RepairDamage&) = default;
};

// Offsets [begin, end) that the repaired partition will not contain.
struct RepairGap {
    std::uint64_t begin = 0;
    std::uint64_t end = 0;
    std::string reason;

    friend bool operator==(const RepairGap&, const RepairGap&) = default;
};

enum class RepairAction : std::uint8_t {
    // Copy `bytes` of segment `source` into the quarantine directory.
    quarantine = 1,
    // Write segment `target` with `header` followed by `bytes` of segment
    // `source` (empty bytes: a header-only segment). When target == source
    // the new file replaces the old one.
    create_segment = 2,
    // Overwrite the 32-byte header of segment `target` with `header`.
    rewrite_header = 3,
    // Cut segment `target` down to `bytes.end` bytes.
    truncate = 4,
    // Delete segment `target` (its damaged bytes were quarantined first).
    remove_segment = 5,
    // Delete the derived files of segment `target` (index, recovery
    // checkpoint); a fresh index is written at the end.
    remove_index = 6,
};

[[nodiscard]] std::string_view to_string(RepairAction action) noexcept;

struct RepairStep {
    RepairAction action = RepairAction::quarantine;
    std::uint64_t source = 0;
    std::uint64_t target = 0;
    ByteRange bytes{};
    SegmentHeader header{};
    // CRC-32C of `bytes` of `source` when the plan was made (quarantine and
    // create_segment). Applying checks it, so a plan never acts on a file
    // that changed after it was planned.
    std::uint32_t crc = 0;

    friend bool operator==(const RepairStep&, const RepairStep&) = default;
};

// One line describing the step, naming files by their segment file names.
[[nodiscard]] std::string describe(const RepairStep& step);

struct PartitionRepairPlan {
    std::vector<RepairDamage> damage{};
    std::vector<RepairGap> gaps{};
    // The steps, in the order they must run: every read of a segment's old
    // contents happens before any step that changes or removes it.
    std::vector<RepairStep> steps{};
    // Problems repair cannot fix. When non-empty there are no steps and the
    // partition must be restored from a backup.
    std::vector<std::string> unrepairable{};
    // What startup will do on its own, for the operator's information.
    std::vector<std::string> notes{};
    std::uint64_t log_start_before = 0;
    std::uint64_t log_start_after = 0;
    std::uint64_t log_end = 0;  // the next offset to assign, after the repair
    // A REPAIR intent file exists: an earlier apply was interrupted. `steps`
    // are the recorded ones and `quarantine` is where they write.
    bool interrupted = false;
    std::filesystem::path quarantine{};

    [[nodiscard]] bool needed() const noexcept { return !steps.empty(); }
    // Offsets removed by the repair: new gaps plus any advance of the log start.
    [[nodiscard]] std::uint64_t lost_offsets() const noexcept;
};

// Reads the partition directory `dir` and works out how to repair it. Changes
// nothing. I/O errors are errors; damage is described in the plan. The
// caller must hold the data directory's lock (shared is enough) so the
// server is not writing.
[[nodiscard]] Result<PartitionRepairPlan> plan_partition_repair(io::FileSystem& fs,
                                                                const std::filesystem::path& dir);

}  // namespace rivet::storage
