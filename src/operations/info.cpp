#include "operations/info.hpp"

#include <algorithm>
#include <format>
#include <optional>
#include <variant>

#include "base/try.hpp"
#include "catalog/data_directory.hpp"
#include "catalog/metadata_codec.hpp"
#include "operations/inspect.hpp"
#include "operations/inspect_fields.hpp"
#include "operations/json_writer.hpp"
#include "operations/log_reader.hpp"
#include "record/batch_format.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment.hpp"
#include "storage/segment_format.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;

constexpr std::size_t kMagicAndVersion = 6;
constexpr std::size_t kBatchPrefix = 16;  // magic, length, crc, version
constexpr std::uint64_t kMaxFormatBytes = 4096;
constexpr std::string_view kMarkerPrefix = "rivet-data-directory ";

// Rows of the report, in the order they are shown.
enum Row : std::size_t {
    kDataDirectory,
    kSnapshot,
    kMetadataEntry,
    kSegment,
    kMetadataBatch,
    kTopicBatch,
    kIndex,
    kCheckpoint,
    kRepairIntent,
    kRowCount,
};

std::uint64_t le(ByteSpan b, std::size_t at, std::size_t n) {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < n; ++i) {
        v |= std::uint64_t{std::to_integer<std::uint8_t>(b[at + i])} << (8U * i);
    }
    return v;
}

// The version in a FORMAT marker ("rivet-data-directory N\n").
std::optional<std::uint64_t> marker_version(std::string_view text) {
    if (!text.starts_with(kMarkerPrefix) || !text.ends_with('\n')) {
        return std::nullopt;
    }
    const std::string_view digits =
        text.substr(kMarkerPrefix.size(), text.size() - kMarkerPrefix.size() - 1);
    if (digits.empty() || digits.size() > 9
        || !std::all_of(digits.begin(), digits.end(),
                        [](char c) { return c >= '0' && c <= '9'; })) {
        return std::nullopt;
    }
    std::uint64_t v = 0;
    for (const char c : digits) {
        v = v * 10 + static_cast<std::uint64_t>(c - '0');
    }
    return v;
}

class Collector {
  public:
    Collector(io::FileSystem& fs, fs::path root, InfoReport& report)
        : fs_(fs), root_(std::move(root)), report_(report) {}

    void found(Row row, std::uint64_t version, const fs::path& path) {
        FormatVersions& f = report_.formats[row];
        const auto it = std::find_if(f.found.begin(), f.found.end(),
                                     [&](const VersionsFound& v) { return v.version == version; });
        if (it != f.found.end()) {
            ++it->count;
        } else {
            f.found.push_back({.version = version, .count = 1, .first_path = relative(path)});
        }
    }

    void unreadable(Row row, const fs::path& path) {
        FormatVersions& f = report_.formats[row];
        if (f.unreadable++ == 0) {
            f.first_unreadable = relative(path);
        }
    }

    // A file that starts with `magic` and a u16 version.
    Status header(Row row, const fs::path& path, std::uint32_t magic) {
        ++report_.files_read;
        RIVET_ASSIGN_OR_RETURN(const auto file, fs_.open(path, io::OpenMode::read_only));
        RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
        if (size < kMagicAndVersion) {
            unreadable(row, path);
            return {};
        }
        Bytes head(kMagicAndVersion);
        RIVET_TRY(io::read_exact(*file, 0, head, ErrorCode::io_error));
        if (le(head, 0, 4) != magic) {
            unreadable(row, path);
            return {};
        }
        found(row, le(head, 4, 2), path);
        return {};
    }

    // The version of every batch in a segment, walking batch lengths.
    Status batches(Row row, const fs::path& path) {
        RIVET_ASSIGN_OR_RETURN(const auto file, fs_.open(path, io::OpenMode::read_only));
        RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
        storage::ChunkReader reader(*file, size);
        for (std::uint64_t pos = storage::kSegmentHeaderSize; pos < size;) {
            RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> prefix,
                                   reader.view(pos, kBatchPrefix));
            if (!prefix.has_value()) {
                unreadable(row, path);  // a torn tail
                return {};
            }
            const std::uint64_t length = le(*prefix, 4, 4);
            if (le(*prefix, 0, 4) != record::kBatchMagic || length < record::kBatchHeaderSize
                || length > size - pos) {
                unreadable(row, path);
                return {};
            }
            ++report_.batches_read;
            found(row, le(*prefix, 12, 2), path);
            pos += length;
        }
        return {};
    }

    // Every file of a partition directory.
    Status partition(const fs::path& dir, Row batch_row, bool scan_batches) {
        RIVET_ASSIGN_OR_RETURN(std::vector<std::string> names, fs_.list_directory(dir));
        std::sort(names.begin(), names.end());
        for (const std::string& name : names) {
            const fs::path path = dir / name;
            if (storage::parse_segment_file_name(name)) {
                RIVET_TRY(header(kSegment, path, storage::kSegmentMagic));
                if (scan_batches) {
                    RIVET_TRY(batches(batch_row, path));
                }
            } else if (parse_index_file_name(name)) {
                RIVET_TRY(header(kIndex, path, storage::kIndexMagic));
            } else if (storage::parse_checkpoint_file_name(name)) {
                RIVET_TRY(header(kCheckpoint, path, storage::kCheckpointMagic));
            } else if (name == storage::kRepairIntentName) {
                RIVET_TRY(header(kRepairIntent, path, storage::kRepairIntentMagic));
            }
        }
        return {};
    }

  private:
    [[nodiscard]] std::string relative(const fs::path& path) const {
        return path.lexically_relative(root_).generic_string();
    }

    io::FileSystem& fs_;
    fs::path root_;
    InfoReport& report_;
};

bool all_digits(std::string_view s) {
    return !s.empty()
           && std::all_of(s.begin(), s.end(), [](char c) { return c >= '0' && c <= '9'; });
}

std::vector<FormatVersions> rows() {
    const auto known_types =
        static_cast<std::uint64_t>(std::variant_size_v<catalog::MetadataEntry>);
    std::vector<std::uint64_t> types;
    for (std::uint64_t t = 1; t <= known_types; ++t) {
        types.push_back(t);
    }
    const std::uint64_t marker = marker_version(catalog::kFormatMarker).value_or(0);
    std::vector<FormatVersions> out(kRowCount);
    out[kDataDirectory] = {
        .structure = "data directory (FORMAT)", .unit = "file", .readable = {marker}};
    out[kSnapshot] = {
        .structure = "catalog snapshot", .unit = "file", .readable = {catalog::kSnapshotVersion}};
    out[kMetadataEntry] = {.structure = "metadata-log entry", .unit = "entry", .readable = types};
    out[kSegment] = {
        .structure = "segment", .unit = "file", .readable = {storage::kSegmentFormatVersion}};
    out[kMetadataBatch] = {.structure = "record batch (metadata log)",
                           .unit = "batch",
                           .readable = {record::kBatchFormatVersion}};
    out[kTopicBatch] = {.structure = "record batch (topic data)",
                        .unit = "batch",
                        .readable = {record::kBatchFormatVersion}};
    out[kIndex] = {
        .structure = "index", .unit = "file", .readable = {storage::kIndexFormatVersion}};
    out[kCheckpoint] = {.structure = "recovery checkpoint",
                        .unit = "file",
                        .readable = {storage::kCheckpointVersion}};
    out[kRepairIntent] = {
        .structure = "repair intent", .unit = "file", .readable = {storage::kRepairIntentVersion}};
    return out;
}

// "1 file", "3 files", "2 batches", "5 entries".
std::string counted(std::uint64_t n, std::string_view unit) {
    if (n == 1) {
        return std::format("1 {}", unit);
    }
    if (unit == "batch") {
        return std::format("{} batches", n);
    }
    if (unit == "entry") {
        return std::format("{} entries", n);
    }
    return std::format("{} {}s", n, unit);
}

// "1", "1, 3", "1-6": runs of consecutive versions collapsed.
std::string version_list(const std::vector<std::uint64_t>& versions) {
    std::string out;
    for (std::size_t i = 0; i < versions.size();) {
        std::size_t j = i;
        while (j + 1 < versions.size() && versions[j + 1] == versions[j] + 1) {
            ++j;
        }
        out += (out.empty() ? "" : ", ") + std::to_string(versions[i]);
        if (j > i) {
            out += "-" + std::to_string(versions[j]);
        }
        i = j + 1;
    }
    return out;
}

}  // namespace

bool FormatVersions::readable_version(std::uint64_t v) const noexcept {
    return std::find(readable.begin(), readable.end(), v) != readable.end();
}

Result<InfoReport> describe_data_directory(io::FileSystem& fs, const fs::path& root,
                                           const InfoOptions& options) {
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(root));
    if (!exists) {
        return make_error(ErrorCode::not_found, "{} does not exist", root.string());
    }
    RIVET_ASSIGN_OR_RETURN(const bool has_format, fs.exists(root / "FORMAT"));
    if (!has_format) {
        return make_error(ErrorCode::not_found,
                          "{} is not a Rivet data directory (no FORMAT marker)", root.string());
    }
    InfoReport report{.data_dir = root, .formats = rows()};
    RIVET_ASSIGN_OR_RETURN(const auto lock, lock_for_reading(fs, root, options.take_lock));
    report.locked = lock != nullptr;
    Collector collect(fs, root, report);

    // FORMAT
    ++report.files_read;
    RIVET_ASSIGN_OR_RETURN(const auto format_file,
                           fs.open(root / "FORMAT", io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t format_size, format_file->size());
    std::optional<std::uint64_t> marker;
    if (format_size <= kMaxFormatBytes) {
        RIVET_ASSIGN_OR_RETURN(const Bytes text,
                               io::read_file(fs, root / "FORMAT", kMaxFormatBytes));
        marker = marker_version(as_string_view(text));
    }
    if (marker) {
        collect.found(kDataDirectory, *marker, root / "FORMAT");
    } else {
        collect.unreadable(kDataDirectory, root / "FORMAT");
    }

    // The catalog.
    const fs::path snapshot = root / "meta" / "snapshot";
    RIVET_ASSIGN_OR_RETURN(const bool has_snapshot, fs.exists(snapshot));
    if (has_snapshot) {
        RIVET_TRY(collect.header(kSnapshot, snapshot, catalog::kSnapshotMagic));
    }
    const fs::path log = root / "meta" / "log";
    RIVET_ASSIGN_OR_RETURN(const bool has_log, fs.exists(log));
    if (has_log) {
        RIVET_TRY(collect.partition(log, kMetadataBatch, /*scan_batches=*/true));
        std::vector<Finding> ignored;  // verify's business
        const BatchVisitor types = [&](std::uint64_t, const record::BatchHeader& header,
                                       ByteSpan batch) -> Result<bool> {
            record::RecordIterator records(batch, header);
            for (;;) {
                RIVET_ASSIGN_OR_RETURN(const std::optional<record::RecordView> rec, records.next());
                if (!rec.has_value()) {
                    return true;
                }
                if (rec->value.size() < 2) {
                    collect.unreadable(kMetadataEntry, log);
                    continue;
                }
                collect.found(kMetadataEntry, le(rec->value, 0, 2), log);
            }
        };
        RIVET_ASSIGN_OR_RETURN(
            const PartitionScan scan,
            scan_partition(fs, root, "meta/log", {.check_indexes = false}, ignored, &types));
        (void)scan;
    }

    // Topic partitions.
    FormatVersions& topic_batches = report.formats[kTopicBatch];
    topic_batches.scanned = options.scan_batches;
    if (!options.scan_batches) {
        topic_batches.note = "not read; --scan-batches reads the header of every batch";
    }
    RIVET_ASSIGN_OR_RETURN(const bool has_topics, fs.exists(root / "topics"));
    if (has_topics) {
        RIVET_ASSIGN_OR_RETURN(std::vector<std::string> topics, fs.list_directory(root / "topics"));
        std::sort(topics.begin(), topics.end());
        for (const std::string& topic : topics) {
            if (!all_digits(topic)) {
                continue;
            }
            Result<std::vector<std::string>> partitions =
                fs.list_directory(root / "topics" / topic);
            if (!partitions.ok()) {
                report.notes.push_back(
                    std::format("cannot list topics/{}: {}", topic, partitions.error().message()));
                continue;
            }
            std::sort(partitions->begin(), partitions->end());
            for (const std::string& p : *partitions) {
                if (all_digits(p)) {
                    RIVET_TRY(collect.partition(root / "topics" / topic / p, kTopicBatch,
                                                options.scan_batches));
                }
            }
        }
    }

    for (FormatVersions& f : report.formats) {
        std::sort(
            f.found.begin(), f.found.end(),
            [](const VersionsFound& a, const VersionsFound& b) { return a.version < b.version; });
        for (const VersionsFound& v : f.found) {
            if (!f.readable_version(v.version)) {
                report.problems.push_back(std::format(
                    "{} of {} {} {} (first: {}); this build reads {}", counted(v.count, f.unit),
                    f.structure, f.unit == "entry" ? "type" : "version", v.version, v.first_path,
                    version_list(f.readable)));
            }
        }
        if (f.unreadable > 0) {
            report.notes.push_back(
                std::format("{} of {} could not be read far enough to show a version (first: "
                            "{}); rivet-admin verify says why",
                            counted(f.unreadable, f.unit), f.structure, f.first_unreadable));
        }
    }
    return report;
}

std::string render_text(const InfoReport& report, std::string_view tool_version) {
    std::string out =
        std::format("rivet-admin info {}{} (this build: rivet-admin {})\n",
                    report.data_dir.string(), report.locked ? "" : " (not locked)", tool_version);
    out += std::format("  {:<29} {:<12} {}\n", "structure", "this build", "present");
    for (const FormatVersions& f : report.formats) {
        std::string present;
        for (const VersionsFound& v : f.found) {
            present += std::format("{}{} ({}){}", present.empty() ? "" : ", ", v.version,
                                   counted(v.count, f.unit),
                                   f.readable_version(v.version) ? "" : " UNREADABLE");
        }
        if (f.unreadable > 0) {
            present += std::format("{}{} unreadable", present.empty() ? "" : ", ", f.unreadable);
        }
        if (!f.scanned) {
            present = f.note;
        } else if (present.empty()) {
            present = "none";
        }
        out += std::format("  {:<29} {:<12} {}\n", f.structure, version_list(f.readable), present);
    }
    out += std::format("  read {} files and {} batch headers\n", report.files_read,
                       report.batches_read);
    for (const std::string& n : report.notes) {
        out += "  note: " + n + "\n";
    }
    if (report.compatible()) {
        out += "  result: this build reads every version present\n";
    } else {
        out += std::format("  result: {} incompatible\n", report.problems.size());
        for (const std::string& p : report.problems) {
            out += "    " + p + "\n";
        }
    }
    return out;
}

std::string render_json(const InfoReport& report, std::string_view tool_version) {
    std::string out;
    JsonWriter w(out);
    w.begin_object();
    w.key("schema_version").number(std::uint64_t{1});
    w.key("tool").string("rivet-admin info");
    w.key("tool_version").string(tool_version);
    w.key("data_dir").string(report.data_dir.string());
    w.key("locked").boolean(report.locked);
    w.key("compatible").boolean(report.compatible());
    w.key("formats").begin_array();
    for (const FormatVersions& f : report.formats) {
        w.begin_object();
        w.key("structure").string(f.structure);
        w.key("unit").string(f.unit);
        w.key("readable").begin_array();
        for (const std::uint64_t v : f.readable) {
            w.number(v);
        }
        w.end_array();
        w.key("scanned").boolean(f.scanned);
        w.key("found").begin_array();
        for (const VersionsFound& v : f.found) {
            w.begin_object();
            w.key("version").number(v.version);
            w.key("count").number(v.count);
            w.key("first_path").string(v.first_path);
            w.key("readable").boolean(f.readable_version(v.version));
            w.end_object();
        }
        w.end_array();
        w.key("unreadable").number(f.unreadable);
        w.key("first_unreadable");
        if (f.first_unreadable.empty()) {
            w.null();
        } else {
            w.string(f.first_unreadable);
        }
        w.end_object();
    }
    w.end_array();
    w.key("files_read").number(report.files_read);
    w.key("batches_read").number(report.batches_read);
    w.key("problems").begin_array();
    for (const std::string& p : report.problems) {
        w.string(p);
    }
    w.end_array();
    w.key("notes").begin_array();
    for (const std::string& n : report.notes) {
        w.string(n);
    }
    w.end_array();
    w.end_object();
    out.push_back('\n');
    return out;
}

}  // namespace rivet::operations
