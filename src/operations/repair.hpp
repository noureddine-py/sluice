#pragma once

// rivet-admin repair: explicit, destructive repair of damaged partitions
// (ADR 0006, docs/operations/rivet-admin.md "repair").
//
// Without `apply` the command plans: it reads the data directory under the
// shared lock and reports, per damaged partition, the byte ranges it would
// remove, the offsets that would be lost and every step it would take. It
// changes nothing. With `apply` it takes the exclusive lock (so rivetd must
// be stopped and cannot start meanwhile), plans again and carries the plans
// out, copying every removed byte range into the quarantine directory
// first. Partitions are independent: one that cannot be repaired does not
// stop the others.

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"
#include "operations/log_reader.hpp"
#include "storage/repair.hpp"
#include "storage/repair_apply.hpp"

namespace rivet::operations {

struct RepairOptions {
    bool apply = false;
    // Required with `apply`. Receives <topic id>/<partition>/<segment>.<begin>-<end>
    // files. Must be outside the data directory.
    std::filesystem::path quarantine{};
};

struct PartitionRepair {
    std::string topic;
    std::uint64_t topic_id = 0;
    std::uint32_t partition = 0;
    std::string path;  // partition directory, relative to the data directory
    storage::PartitionRepairPlan plan;
    std::optional<storage::RepairOutcome> outcome{};  // when applied successfully
    std::string error{};                              // when applying failed
};

struct RepairReport {
    std::filesystem::path data_dir;
    bool apply = false;
    std::filesystem::path quarantine{};
    bool catalog_usable = true;
    std::vector<Finding> catalog_findings{};
    std::size_t partitions_checked = 0;
    // Partitions with anything to report: planned or applied repairs,
    // unrepairable damage, or notes about what startup will do.
    std::vector<PartitionRepair> partitions{};
    std::vector<std::string> notes{};

    // Something is still to do or cannot be done: planned but not applied,
    // unrepairable, a failed application, or an unusable catalog.
    [[nodiscard]] bool clean() const noexcept;
    [[nodiscard]] std::size_t needing_repair() const noexcept;
    [[nodiscard]] std::size_t unrepairable() const noexcept;
    [[nodiscard]] std::uint64_t lost_offsets() const noexcept;
};

// Errors mean the command could not run at all: missing directory, not a
// data directory, unsupported format, locked, a quarantine directory inside
// the data directory (invalid_argument), or an I/O failure while planning.
[[nodiscard]] Result<RepairReport> repair_data_directory(io::FileSystem& fs,
                                                         const std::filesystem::path& root,
                                                         const RepairOptions& options);

[[nodiscard]] std::string render_text(const RepairReport& report);
// Schema: docs/operations/rivet-admin.md, "repair --json".
[[nodiscard]] std::string render_json(const RepairReport& report);

}  // namespace rivet::operations
