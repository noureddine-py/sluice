#pragma once

// rivet-admin export: the records of one topic as JSON lines, read-only.
//
// One line per record, in offset order per partition (partitions in index
// order), produced batch by batch: memory is bounded by one batch (at most
// the format's 64 MiB cap) plus one output line. Records come from what
// startup would keep (a torn tail is not exported); a partition with damage
// that startup would refuse is exported up to the damage and reported.
//
// Line schema (docs/operations/rivet-admin.md, "export"):
//   {"topic":..., "partition":N, "offset":N, "timestamp_ms":N,
//    "key":<base64>|null, "value":<base64>,
//    "headers":[{"name":<base64>, "value":<base64>}, ...]}

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"
#include "operations/log_reader.hpp"

namespace rivet::operations {

struct ExportRequest {
    std::string topic{};
    std::optional<std::uint32_t> partition{};  // all partitions if absent
    std::uint64_t from_offset = 0;             // inclusive
    std::optional<std::uint64_t> to_offset{};  // exclusive
    bool take_lock = true;
};

struct ExportSummary {
    std::uint64_t records = 0;
    std::vector<Finding> findings;  // damage met while exporting
};

// Calls `emit` with each JSON line (without the newline). Fails with
// not_found for an unknown topic or partition, invalid_argument for an empty
// range, and the open_data_directory errors.
[[nodiscard]] Result<ExportSummary> export_records(
    io::FileSystem& fs, const std::filesystem::path& root, const ExportRequest& request,
    const std::function<void(std::string_view line)>& emit);

}  // namespace rivet::operations
