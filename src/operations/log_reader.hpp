#pragma once

// Read-only inspection of partition logs (docs/contracts/storage-format.md).
//
// storage::Segment and storage::PartitionLog repair what they open (truncate
// torn tails, rewrite headers, write rebuilt indexes); the operations tools
// must never write. This reader implements the documented format
// independently and reports what recovery would do instead of doing it:
// what it would keep, truncate or rebuild, and what would fail the
// partition. Every batch is fully validated (checksum and record structure),
// sealed segments included.

#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "io/file_system.hpp"
#include "record/batch_format.hpp"

namespace rivet::operations {

enum class Severity : std::uint8_t {
    error,    // data at risk, or startup would fail the partition or refuse to start
    warning,  // startup repairs it (torn tail, leftover, missing index) or ignores it
};

[[nodiscard]] std::string_view to_string(Severity severity) noexcept;

struct Finding {
    Severity severity = Severity::error;
    std::string path;  // relative to the data directory
    std::string message;
    std::optional<std::uint64_t> position{};  // byte position within `path`
};

// Called for every valid batch, in offset order, with its position in the
// segment. Return false to stop the scan early.
using BatchVisitor =
    std::function<Result<bool>(std::uint64_t position, const record::BatchHeader&, ByteSpan)>;

// The state of a sealed segment's index file, as checked by scan_partition.
enum class IndexState : std::uint8_t {
    not_checked,  // the active segment (its index lives in memory), or checking was off
    missing,
    rejected,   // fails validation; startup rebuilds it
    disagrees,  // passes validation but points at the wrong batches; startup rebuilds it
    valid,
};

struct SegmentScan {
    std::string name;
    std::uint64_t base_offset = 0;  // from the file name
    std::uint64_t file_size = 0;
    bool header_valid = false;
    std::string header_problem{};
    bool unsupported_version = false;  // or flags this build does not know
    // The header declares a repair gap before this segment (storage-format.md,
    // "Offset gaps").
    bool follows_gap = false;
    std::optional<std::int64_t> created_ms{};
    std::uint64_t valid_end = 0;    // bytes recovery keeps; 0 if the header is not valid
    std::uint64_t next_offset = 0;  // one past the last valid record
    std::uint64_t batches = 0;
    std::uint64_t records = 0;
    // Why the scan stopped before the end of the file, and where.
    std::string damage{};
    std::optional<std::uint64_t> damage_position{};
    // A checksum-valid batch exists after the damage: corruption in the
    // middle of the log rather than a torn tail.
    std::optional<std::uint64_t> valid_batch_after{};
    bool stopped_by_visitor = false;
    IndexState index = IndexState::not_checked;

    struct BatchStart {
        std::uint64_t base_offset;
        std::uint64_t position;
        std::int64_t running_max_timestamp_ms;
    };
    std::vector<BatchStart> batch_starts{};  // for checking the index
};

// Scans `path` without modifying it. Errors are I/O failures and visitor
// errors only; format problems are described in the result.
[[nodiscard]] Result<SegmentScan> scan_segment(io::FileSystem& fs,
                                               const std::filesystem::path& path,
                                               std::uint64_t base_offset,
                                               const BatchVisitor* visitor);

// Offsets [begin, end) that a repair removed: declared by the follows_gap
// flag of the segment starting at `end`.
struct DeclaredGap {
    std::uint64_t begin = 0;
    std::uint64_t end = 0;
};

struct PartitionScan {
    std::vector<SegmentScan> segments;
    std::vector<DeclaredGap> gaps{};
    bool repair_pending = false;  // a REPAIR intent file is present
    std::uint64_t log_start_offset = 0;
    std::uint64_t log_end_offset = 0;  // what startup would expose
    std::uint64_t records = 0;
    std::uint64_t bytes = 0;  // bytes startup keeps
    bool recovers = true;     // false if startup would put the partition in the failed state
    bool exists = true;
};

struct PartitionScanOptions {
    bool check_indexes = true;
    // Visit only segments that may hold offsets at or above this one (export).
    std::uint64_t first_offset = 0;
    // Stop at the first damage that would fail the partition, rather than
    // scanning on for further findings (export: never emit past a gap).
    bool stop_at_damage = false;
};

// Scans the partition directory `root / rel_dir`, appending findings (paths
// relative to `root`) and calling `visitor` for every batch startup would
// keep, in order.
[[nodiscard]] Result<PartitionScan> scan_partition(io::FileSystem& fs,
                                                   const std::filesystem::path& root,
                                                   const std::filesystem::path& rel_dir,
                                                   const PartitionScanOptions& options,
                                                   std::vector<Finding>& findings,
                                                   const BatchVisitor* visitor);

// Parses "<20 decimal digits>.idx"; nullopt for any other name.
[[nodiscard]] std::optional<std::uint64_t> parse_index_file_name(std::string_view name);

// Limits that accept every batch the format allows: recovery checks
// structure, not the (configurable) topic limits.
[[nodiscard]] record::BatchLimits format_limits() noexcept;

}  // namespace rivet::operations
