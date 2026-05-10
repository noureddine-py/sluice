#pragma once

// Carrying out a partition repair plan (ADR 0006) so that an interruption at
// any point can be finished by running it again.
//
// Before the first change, the steps are recorded in a REPAIR intent file in
// the partition directory, written atomically and checksummed. While it
// exists, recovery refuses the partition ("an interrupted repair is
// pending"), so a half-repaired partition is never served. Every step checks
// whether its effect is already present and skips itself if so; the intent
// is removed only after the last step and a directory sync.
//
// Ordering within the plan (repair.hpp) guarantees that every step that
// reads a segment's old contents runs before any step that changes them,
// and each removed range is durable in the quarantine directory before the
// first destructive step.
//
// Intent file encoding (little-endian):
//
//   u32 magic "RVRP"   u16 version = 1   u16 flags = 0
//   u32 n, n bytes     quarantine directory (absolute path)
//   u32 count, then per step:
//     u8 action  u8 reserved = 0  u16 header flags
//     u64 source  u64 target  u64 bytes.begin  u64 bytes.end
//     u64 header base offset  i64 header created_ms  u32 crc
//   u32 CRC-32C of all preceding bytes

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "io/file_system.hpp"
#include "storage/repair.hpp"

namespace rivet::storage {

inline constexpr std::uint32_t kRepairIntentMagic = 0x50525652;  // "RVRP"
inline constexpr std::uint16_t kRepairIntentVersion = 1;

struct RepairIntent {
    std::filesystem::path quarantine;
    std::vector<RepairStep> steps;

    friend bool operator==(const RepairIntent&, const RepairIntent&) = default;
};

[[nodiscard]] Bytes encode_repair_intent(const RepairIntent& intent);
// corrupt_data for anything malformed, unsupported_format for another version.
[[nodiscard]] Result<RepairIntent> decode_repair_intent(ByteSpan data);

// The intent left in `dir` by an interrupted repair, or nullopt if there is
// none.
[[nodiscard]] Result<std::optional<RepairIntent>> read_repair_intent(
    io::FileSystem& fs, const std::filesystem::path& dir);

// Where a quarantine step stores its bytes, inside the quarantine directory:
// "<segment file name>.<begin>-<end>".
[[nodiscard]] std::filesystem::path quarantine_file(const std::filesystem::path& quarantine,
                                                    const RepairStep& step);

// Whether one recorded step's effect is already present. This is the one
// judgement both sides use: apply_partition_repair skips a done step,
// stops at a blocked one with corrupt_data and `detail` as the reason,
// and carries out a pending one; rivet-admin inspect reports the same.
enum class RepairStepState : std::uint8_t {
    done,     // its effect is present; applying again skips it
    pending,  // not done yet
    blocked,  // cannot complete as recorded: the files disagree with the intent
};

[[nodiscard]] std::string_view to_string(RepairStepState state) noexcept;

struct RepairStepStatus {
    RepairStepState state = RepairStepState::pending;
    // Why a step is blocked, or what a pending one lacks; may be empty.
    std::string detail{};
};

// `dir` is the partition directory and `quarantine` the intent's quarantine
// directory. Reads only.
[[nodiscard]] Result<RepairStepStatus> repair_step_status(io::FileSystem& fs,
                                                          const std::filesystem::path& dir,
                                                          const std::filesystem::path& quarantine,
                                                          const RepairStep& step);

struct RepairOutcome {
    std::size_t steps_run = 0;
    std::size_t steps_already_done = 0;  // found complete when resuming
    std::uint64_t bytes_quarantined = 0;
    std::uint64_t bytes_copied = 0;  // into new segment files
};

// Carries out `plan` in the partition directory `dir`. Removed bytes are
// copied into `quarantine` (created if missing), which should not be on the
// device that was damaged and must not be inside the data directory; the
// caller checks the latter. For an interrupted plan pass the recorded
// directory (plan.quarantine) or an empty path.
//
// Before writing anything, checks that every source range still has the
// checksum it had when the plan was made (corrupt_data if not). Refuses a
// plan with unrepairable problems (invalid_argument). The caller must hold
// the data directory's exclusive lock.
[[nodiscard]] Result<RepairOutcome> apply_partition_repair(io::FileSystem& fs,
                                                           const std::filesystem::path& dir,
                                                           const PartitionRepairPlan& plan,
                                                           const std::filesystem::path& quarantine);

}  // namespace rivet::storage
