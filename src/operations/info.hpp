#pragma once

// rivet-admin info: a compatibility report for a data directory
// (docs/operations/rivet-admin.md "info", docs/operations/compatibility.md).
//
// Every persistent structure carries a version (storage-format.md,
// metadata.md). This report lists each version present in the directory
// next to the versions this build reads, so that before an upgrade or a
// downgrade the operator can run the target release's rivet-admin and
// know whether its rivetd will read everything, without starting it.
//
// It reads only the version fields: FORMAT, every segment, index,
// checkpoint and repair-intent header, the snapshot header, the header of
// every record batch in the metadata log, and the type of every
// metadata-log entry. Batches in topic partitions are read only with
// scan_batches, since that reads all the data. It never writes, and it
// works on a directory of any FORMAT version.

#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"

namespace rivet::operations {

struct VersionsFound {
    std::uint64_t version = 0;
    std::uint64_t count = 0;  // files, batches or entries
    std::string first_path;   // relative to the data directory
};

struct FormatVersions {
    std::string structure;                // "data directory", "segment", ...
    std::string unit;                     // what is counted: "file", "batch", "entry"
    std::vector<std::uint64_t> readable;  // the versions this build reads
    std::vector<VersionsFound> found{};   // by version
    // Present but not readable far enough to show a version: too short or
    // without the structure's magic (damage; rivet-admin verify says more).
    std::uint64_t unreadable = 0;
    std::string first_unreadable{};
    bool scanned = true;  // false: not looked at (see `note`)
    std::string note{};

    [[nodiscard]] bool readable_version(std::uint64_t v) const noexcept;
};

struct InfoOptions {
    bool take_lock = true;
    // Read the header of every batch in every topic partition too.
    bool scan_batches = false;
};

struct InfoReport {
    std::filesystem::path data_dir;
    bool locked = false;
    std::vector<FormatVersions> formats{};
    std::uint64_t files_read = 0;
    std::uint64_t batches_read = 0;
    // Versions present that this build cannot read, one line each.
    std::vector<std::string> problems{};
    std::vector<std::string> notes{};

    [[nodiscard]] bool compatible() const noexcept { return problems.empty(); }
};

// Errors mean the report could not be made: missing, not a data directory
// (no FORMAT), locked by rivetd (unavailable), or an I/O failure.
[[nodiscard]] Result<InfoReport> describe_data_directory(io::FileSystem& fs,
                                                         const std::filesystem::path& root,
                                                         const InfoOptions& options);

// `tool_version` names the build reporting (rivet-admin's version).
[[nodiscard]] std::string render_text(const InfoReport& report, std::string_view tool_version);
// Schema: docs/operations/rivet-admin.md, "info --json".
[[nodiscard]] std::string render_json(const InfoReport& report, std::string_view tool_version);

}  // namespace rivet::operations
