#pragma once

// rivet-admin verify: read-only integrity inspection of a data directory.
//
// Checks FORMAT, the catalog (snapshot and metadata-log replay), every
// partition of every active topic (segment headers, a full checksum and
// record-structure scan of sealed and active segments, offset continuity,
// torn tails, mid-log corruption, sealed-segment indexes) and the files
// around them (orphaned topic directories, trash, leftovers, unknown files).
// It reports what startup would repair or refuse; it never modifies a file.

#include <filesystem>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"
#include "operations/catalog_reader.hpp"

namespace rivet::operations {

struct VerifyOptions {
    bool take_lock = true;
};

struct PartitionSummary {
    std::string topic;
    std::uint64_t topic_id = 0;
    std::uint32_t partition = 0;
    std::size_t segments = 0;
    std::uint64_t log_start_offset = 0;
    std::uint64_t log_end_offset = 0;
    std::uint64_t records = 0;
    std::uint64_t bytes = 0;
    bool recovers = true;
};

struct VerifyReport {
    std::filesystem::path data_dir;
    bool locked = false;  // whether LOCK was held during the inspection
    bool snapshot_present = false;
    std::uint64_t snapshot_applied_offset = 0;
    std::uint64_t metadata_log_start = 0;
    std::uint64_t metadata_log_end = 0;
    std::uint64_t entries_replayed = 0;
    std::uint64_t incarnation = 0;
    bool catalog_usable = true;
    std::size_t topics = 0;
    std::vector<PartitionSummary> partitions;
    std::vector<Finding> findings;
    std::vector<std::string> notes;  // informational; not findings

    [[nodiscard]] bool clean() const noexcept { return findings.empty(); }
};

// Errors mean the directory could not be inspected at all: missing, not a
// data directory, unsupported format, locked, or an I/O failure.
[[nodiscard]] Result<VerifyReport> verify_data_directory(io::FileSystem& fs,
                                                         const std::filesystem::path& root,
                                                         const VerifyOptions& options);

[[nodiscard]] std::string render_text(const VerifyReport& report);
// Schema: docs/operations/rivet-admin.md, "verify --json".
[[nodiscard]] std::string render_json(const VerifyReport& report);

}  // namespace rivet::operations
