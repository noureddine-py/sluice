#pragma once

// rivet-admin inspect: offline, read-only diagnostics for one file (or the
// metadata log) of a data directory (docs/operations/rivet-admin.md,
// "inspect").
//
// verify says what is wrong and where ("mid-log corruption at byte P", "the
// index disagrees with the log", "a repair is pending"). inspect shows the
// bytes and structures involved, so an operator can judge the damage before
// choosing between a restore, a repair and an export:
//
//   segment (*.log)       header and flags, then every batch: position,
//                         offsets, timestamps, size, attributes, compression,
//                         producer fields and checksum; optionally records.
//                         Damage is reported as byte ranges, with the scan
//                         resuming at the next valid batch. --around P shows
//                         the batch or damaged range at byte P, the valid
//                         batches on either side, and a bounded hex dump.
//   index (*.idx)         header and entries, the decoder's verdict, and
//   checkpoint (*.ckp)    whether every entry agrees with the segment; for a
//                         checkpoint also its durable prefix and producer
//                         batches.
//   REPAIR                the recorded steps and which of them are done.
//   meta/snapshot         header, checksum and the catalog state it holds.
//   meta/log              every metadata-log entry, decoded.
//   FORMAT                the marker against the one this build reads.
//
// The storage and catalog decoders judge validity; the field readers in
// inspect_fields.hpp show what a damaged file still contains and where
// decoding stopped. Nothing is ever written. Memory is bounded: segments are
// read a chunk at a time (one batch at most in memory) and listings stop at
// `limit` elements, though counting and checking go on to the end.

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"
#include "operations/inspect_fields.hpp"
#include "operations/log_reader.hpp"
#include "record/batch_format.hpp"

namespace rivet::operations {

enum class InspectKind : std::uint8_t {
    segment,
    index,
    checkpoint,
    repair_intent,
    snapshot,
    metadata_log,
    format,
};

[[nodiscard]] std::string_view to_string(InspectKind kind) noexcept;
// "segment", "index", "checkpoint", "repair-intent", "snapshot",
// "metadata-log", "format"; nullopt otherwise.
[[nodiscard]] std::optional<InspectKind> parse_inspect_kind(std::string_view name) noexcept;

inline constexpr std::size_t kMaxPreviewBytes = 4096;
inline constexpr std::size_t kMaxContextBytes = 4096;

struct InspectOptions {
    bool take_lock = true;
    // The kind of file; by default it follows from the file name.
    std::optional<InspectKind> kind{};
    // Segments: decode and list records too.
    bool records = false;
    // Key and value bytes shown per record (at most kMaxPreviewBytes).
    std::size_t preview_bytes = 64;
    // Batches, records, entries or steps listed; the rest are counted and
    // checked but not listed. 0 lists none.
    std::size_t limit = 1000;
    // Segments: show the neighbourhood of this byte position instead of the
    // listing.
    std::optional<std::uint64_t> around{};
    // Bytes of hex dump on each side of `around` (at most kMaxContextBytes).
    std::size_t context_bytes = 256;
};

// ---- segments ----

struct RecordSummary {
    std::uint64_t offset = 0;
    std::int64_t timestamp_ms = 0;
    std::optional<std::size_t> key_size{};
    std::string key{};  // escaped, at most preview_bytes of it
    std::size_t value_size = 0;
    std::string value{};  // escaped, at most preview_bytes of it
    std::size_t headers = 0;
};

struct BatchSummary {
    std::uint64_t position = 0;
    std::uint32_t length = 0;
    std::uint64_t base_offset = 0;
    std::uint64_t last_offset = 0;
    std::uint32_t record_count = 0;
    std::int64_t first_timestamp_ms = 0;
    std::int64_t max_timestamp_ms = 0;
    std::uint16_t attributes = 0;
    std::string compression{};  // "none", "zstd"
    std::optional<record::ProducerInfo> producer{};
    std::uint32_t crc = 0;  // stored; it matched
    std::vector<RecordSummary> records{};
    // Records could not be listed (an error after the checksum matched).
    std::string records_problem{};

    [[nodiscard]] std::uint64_t end() const noexcept { return position + length; }
};

// Bytes [begin, end) of a segment that hold no valid batch in sequence.
struct DamagedRange {
    std::uint64_t begin = 0;
    std::uint64_t end = 0;
    std::string reason{};  // why the batch expected at `begin` was rejected
    // A valid batch starts at `end` (false: the damage runs to the end of
    // the file, which in the active segment is a torn tail).
    bool valid_batch_after = false;
};

// A valid batch whose base offset is beyond the one expected (offsets
// within a segment must be contiguous).
struct OffsetJump {
    std::uint64_t position = 0;
    std::uint64_t expected = 0;
    std::uint64_t found = 0;
};

struct AroundWindow {
    std::uint64_t position = 0;
    // "header", "batch", "damage" or "end".
    std::string where{};
    std::optional<BatchSummary> containing{};  // where == "batch"
    std::optional<DamagedRange> damage{};      // where == "damage"
    std::optional<BatchSummary> before{};      // the last valid batch ending at or before it
    std::optional<BatchSummary> after{};       // the first valid batch starting after it
    std::uint64_t dump_begin = 0;
    Bytes dump{};
};

struct SegmentReport {
    std::uint64_t file_size = 0;
    std::optional<std::uint64_t> name_base_offset{};
    SegmentHeaderFields header{};
    std::string header_problem{};  // decode_segment_header's verdict; empty if accepted
    bool follows_gap = false;
    std::uint64_t batches = 0;  // valid batches, listed or not
    std::uint64_t records = 0;
    std::uint64_t valid_bytes = 0;  // bytes in valid batches
    std::optional<std::uint64_t> first_offset{};
    std::optional<std::uint64_t> last_offset{};
    std::vector<BatchSummary> listed{};
    bool with_records = false;  // records were asked for
    std::size_t records_listed = 0;
    std::vector<DamagedRange> damage{};
    std::vector<OffsetJump> jumps{};
    bool scan_cut_short = false;  // stopped at kMaxDamagedRanges damaged ranges
    std::optional<AroundWindow> around{};
};

inline constexpr std::size_t kMaxDamagedRanges = 1000;

// ---- index and checkpoint ----

// Whether the entries of an index or checkpoint point at real batches.
struct Agreement {
    bool segment_present = false;
    std::uint64_t segment_size = 0;
    std::uint64_t valid_end = 0;  // end of the segment's valid prefix
    // The first disagreement, naming the entry; empty if they agree.
    std::string problem{};
};

struct IndexReport {
    std::uint64_t file_size = 0;
    std::optional<std::uint64_t> name_base_offset{};
    IndexFields fields{};
    std::string verdict{};  // OffsetIndex::decode against the segment; empty if accepted
    Agreement agreement{};
};

struct CheckpointReport {
    std::uint64_t file_size = 0;
    std::optional<std::uint64_t> name_base_offset{};
    CheckpointFields fields{};
    std::string verdict{};  // decode_recovery_checkpoint; empty if accepted
    Agreement agreement{};
    // Startup uses a checkpoint only for the partition's last segment.
    bool for_active_segment = true;
};

// ---- REPAIR ----

enum class StepStatus : std::uint8_t {
    done,     // its effect is present; applying again would skip it
    pending,  // not done yet
    blocked,  // cannot complete as recorded (named in `note`)
};

[[nodiscard]] std::string_view to_string(StepStatus status) noexcept;

struct RepairStepReport {
    RepairStepFields fields{};
    std::string description{};           // storage::describe() when the step decodes
    std::optional<StepStatus> status{};  // empty when the intent does not decode
    std::string note{};
};

struct RepairIntentReport {
    std::uint64_t file_size = 0;
    RepairIntentFields fields{};
    std::string verdict{};  // decode_repair_intent; empty if accepted
    std::vector<RepairStepReport> steps{};
    std::size_t done = 0;
    std::size_t pending = 0;
    std::size_t blocked = 0;
};

// ---- catalog ----

struct TopicSummary {
    std::uint64_t id = 0;
    std::string name{};
    std::uint32_t partitions = 0;
    std::string state{};
    std::string durability{};
    std::optional<std::int64_t> retention_ms{};
    std::optional<std::uint64_t> retention_bytes{};
    std::uint64_t segment_bytes = 0;
    std::int64_t segment_ms = 0;
    std::uint32_t max_batch_bytes = 0;
    std::int64_t created_ms = 0;
};

struct PositionSummary {
    std::string group{};
    std::uint64_t topic_id = 0;
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
    std::uint64_t generation = 0;
    std::string metadata{};  // escaped
    std::int64_t commit_time_ms = 0;
};

struct SnapshotReport {
    std::uint64_t file_size = 0;
    SnapshotHeaderFields header{};
    std::string verdict{};  // decode_snapshot; empty if accepted
    // The decoded state, when accepted.
    std::uint64_t next_topic_id = 0;
    std::uint64_t incarnation = 0;
    std::size_t topic_count = 0;
    std::size_t position_count = 0;
    std::vector<TopicSummary> topics{};        // the first `limit`
    std::vector<PositionSummary> positions{};  // the first `limit`
};

struct MetadataEntrySummary {
    std::uint64_t offset = 0;
    std::uint16_t type = 0;
    std::string type_name{};  // "unknown" for a type this build does not know
    std::string summary{};    // the entry's fields, or why it does not decode
    bool decodes = true;
};

struct MetadataLogReport {
    std::vector<Finding> findings{};  // from the partition scan, paths relative to meta/log
    std::size_t segments = 0;
    std::uint64_t log_start_offset = 0;
    std::uint64_t log_end_offset = 0;
    std::uint64_t entries = 0;
    std::vector<MetadataEntrySummary> listed{};
    // The first entry that does not decode: decoding of the log stops there.
    std::optional<MetadataEntrySummary> first_undecodable{};
};

struct FormatReport {
    std::string content{};   // escaped
    std::string expected{};  // escaped
    bool matches = false;
};

// ---- the report ----

using InspectBody = std::variant<SegmentReport, IndexReport, CheckpointReport, RepairIntentReport,
                                 SnapshotReport, MetadataLogReport, FormatReport>;

struct InspectReport {
    std::filesystem::path path{};      // as given
    std::filesystem::path data_dir{};  // the enclosing data directory; empty if none
    std::string relative{};            // path within data_dir (or as given)
    bool locked = false;               // the shared lock was held while reading
    InspectKind kind = InspectKind::segment;
    InspectBody body{};
    // Everything wrong with the file, one line each. Empty: it decoded
    // completely and agrees with what it describes.
    std::vector<std::string> problems{};

    [[nodiscard]] bool clean() const noexcept { return problems.empty(); }
};

// Inspects `path`: a file in a data directory, a copy of one (use
// options.kind when its name does not say what it is), or the metadata-log
// directory. Errors mean it could not be read at all: missing, a kind that
// cannot be told, locked by rivetd (unavailable), invalid options
// (invalid_argument) or an I/O failure. Damage is described in the report.
[[nodiscard]] Result<InspectReport> inspect_path(io::FileSystem& fs,
                                                 const std::filesystem::path& path,
                                                 const InspectOptions& options);

[[nodiscard]] std::string render_text(const InspectReport& report);
// Schema: docs/operations/rivet-admin.md, "inspect --json".
[[nodiscard]] std::string render_json(const InspectReport& report);

// The data directory enclosing `path`: the nearest directory at or above it
// that holds a FORMAT file. Empty if there is none.
[[nodiscard]] Result<std::filesystem::path> find_data_directory(io::FileSystem& fs,
                                                                const std::filesystem::path& path);

// A shared lock on `root`'s LOCK, as the read-only tools take it, whatever
// FORMAT says (inspect and info must work on a directory of another
// version). Null without `take_lock` or when there is no LOCK file;
// unavailable, naming the holder, while rivetd runs.
[[nodiscard]] Result<std::unique_ptr<io::FileLock>> lock_for_reading(
    io::FileSystem& fs, const std::filesystem::path& root, bool take_lock);

}  // namespace rivet::operations
