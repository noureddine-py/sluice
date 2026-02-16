#include "operations/verify.hpp"

#include <algorithm>
#include <charconv>
#include <format>
#include <set>

#include "base/try.hpp"
#include "operations/json_writer.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;

std::optional<std::uint64_t> parse_decimal(std::string_view s) {
    std::uint64_t v = 0;
    const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc() || end != s.data() + s.size() || s.empty()
        || (s.size() > 1 && s.front() == '0')) {
        return std::nullopt;
    }
    return v;
}

// Lists `rel` under `root`; a missing directory is reported, not an error.
Result<std::optional<std::vector<std::string>>> list(io::FileSystem& fs, const fs::path& root,
                                                     const fs::path& rel,
                                                     std::vector<Finding>& findings) {
    auto names = fs.list_directory(root / rel);
    if (names.ok()) {
        return std::optional<std::vector<std::string>>(std::move(names).value());
    }
    if (names.code() != ErrorCode::not_found) {
        return std::move(names).error();
    }
    findings.push_back(
        {Severity::warning, rel.generic_string(), "directory is missing; startup recreates it"});
    return std::optional<std::vector<std::string>>();
}

void check_root(io::FileSystem& fs, const fs::path& root, std::vector<Finding>& findings,
                Status& status) {
    const auto entries = list(fs, root, ".", findings);
    if (!entries.ok()) {
        status = entries.error();
        return;
    }
    static const std::set<std::string, std::less<>> kKnown{"FORMAT", "LOCK", "meta", "topics",
                                                           "trash"};
    for (const std::string& name : entries->value_or(std::vector<std::string>{})) {
        if (name == "FORMAT.tmp") {
            findings.push_back(
                {Severity::warning, name, "leftover of an interrupted initialisation; harmless"});
        } else if (!kKnown.contains(name)) {
            findings.push_back({Severity::warning, name, "unknown entry; Rivet ignores it"});
        }
    }
    const auto meta = list(fs, root, "meta", findings);
    if (!meta.ok()) {
        status = meta.error();
        return;
    }
    for (const std::string& name : meta->value_or(std::vector<std::string>{})) {
        if (name == "snapshot.tmp") {
            findings.push_back({Severity::warning, "meta/" + name,
                                "leftover of an interrupted snapshot write; the next snapshot "
                                "overwrites it"});
        } else if (name != "snapshot" && name != "log") {
            findings.push_back(
                {Severity::warning, "meta/" + name, "unknown entry; Rivet ignores it"});
        }
    }
}

}  // namespace

Result<VerifyReport> verify_data_directory(io::FileSystem& fs, const fs::path& root,
                                           const VerifyOptions& options) {
    RIVET_ASSIGN_OR_RETURN(const auto lock, open_data_directory(fs, root, options.take_lock));
    VerifyReport report;
    report.data_dir = root;
    report.locked = lock != nullptr;
    if (!options.take_lock) {
        report.notes.emplace_back(
            "LOCK was not taken (--no-lock): the directory may have changed while it was read");
    } else if (!report.locked) {
        report.notes.emplace_back(
            "LOCK does not exist: no rivetd has opened this directory, so there was nothing to "
            "lock");
    }

    Status status;
    check_root(fs, root, report.findings, status);
    RIVET_TRY(status);

    RIVET_ASSIGN_OR_RETURN(const CatalogView catalog, read_catalog(fs, root, report.findings));
    report.catalog_usable = catalog.usable;
    report.snapshot_present = catalog.snapshot_present;
    report.snapshot_applied_offset = catalog.snapshot_applied_offset;
    report.metadata_log_start = catalog.metadata_log.log_start_offset;
    report.metadata_log_end = catalog.metadata_log.log_end_offset;
    report.entries_replayed = catalog.entries_replayed;
    report.incarnation = catalog.state.incarnation;

    std::set<std::uint64_t> known_ids;
    for (const auto& [id, topic] : catalog.state.topics) {
        known_ids.insert(id);
        if (topic.state == catalog::TopicState::deleting) {
            report.notes.push_back(
                std::format("topic '{}' (id {}) is being deleted; startup completes the deletion",
                            topic.name, id));
            continue;
        }
        ++report.topics;
        const fs::path topic_rel = fs::path("topics") / std::to_string(id);
        for (std::uint32_t p = 0; p < topic.partitions; ++p) {
            RIVET_ASSIGN_OR_RETURN(const PartitionScan scan,
                                   scan_partition(fs, root, topic_rel / std::to_string(p), {},
                                                  report.findings, nullptr));
            report.partitions.push_back({.topic = topic.name,
                                         .topic_id = id,
                                         .partition = p,
                                         .segments = scan.segments.size(),
                                         .log_start_offset = scan.log_start_offset,
                                         .log_end_offset = scan.log_end_offset,
                                         .records = scan.records,
                                         .bytes = scan.bytes,
                                         .recovers = scan.recovers});
            for (const DeclaredGap& gap : scan.gaps) {
                report.notes.push_back(std::format(
                    "{}: offsets [{}, {}) of topic '{}' partition {} were removed by a repair; "
                    "reads skip them",
                    (topic_rel / std::to_string(p)).generic_string(), gap.begin, gap.end,
                    topic.name, p));
            }
        }
        RIVET_ASSIGN_OR_RETURN(const auto partitions, list(fs, root, topic_rel, report.findings));
        for (const std::string& name : partitions.value_or(std::vector<std::string>{})) {
            const auto index = parse_decimal(name);
            if (!index || *index >= topic.partitions) {
                report.findings.push_back({Severity::warning, (topic_rel / name).generic_string(),
                                           "unknown entry in a topic directory; Rivet ignores it"});
            }
        }
    }

    RIVET_ASSIGN_OR_RETURN(const auto topic_dirs, list(fs, root, "topics", report.findings));
    for (const std::string& name : topic_dirs.value_or(std::vector<std::string>{})) {
        const auto id = parse_decimal(name);
        if (!id || !known_ids.contains(*id)) {
            report.findings.push_back({Severity::warning, "topics/" + name,
                                       "directory unknown to the catalog (an interrupted topic "
                                       "creation?); startup removes it"});
        }
    }
    RIVET_ASSIGN_OR_RETURN(const auto trash, list(fs, root, "trash", report.findings));
    for (const std::string& name : trash.value_or(std::vector<std::string>{})) {
        report.findings.push_back(
            {Severity::warning, "trash/" + name, "removal in progress; startup finishes it"});
    }
    return report;
}

std::string render_text(const VerifyReport& report) {
    std::string out = std::format("rivet-admin verify {}\n", report.data_dir.string());
    out += std::format(
        "  catalog     {}; metadata log offsets {}..{}, {} entries replayed; "
        "incarnation {}; {} topics{}\n",
        report.snapshot_present
            ? std::format("snapshot at offset {}", report.snapshot_applied_offset)
            : std::string("no snapshot"),
        report.metadata_log_start, report.metadata_log_end, report.entries_replayed,
        report.incarnation, report.topics,
        report.catalog_usable ? "" : " (UNUSABLE: rivetd would not start)");
    const auto failed = std::count_if(report.partitions.begin(), report.partitions.end(),
                                      [](const PartitionSummary& p) { return !p.recovers; });
    out += std::format("  partitions  {} checked, {} would fail at startup\n",
                       report.partitions.size(), failed);
    for (const PartitionSummary& p : report.partitions) {
        out += std::format(
            "    {:<20} id {:<4} {} segments, offsets {}..{}, {} records, {} bytes{}\n",
            std::format("{}/{}", p.topic, p.partition), p.topic_id, p.segments, p.log_start_offset,
            p.log_end_offset, p.records, p.bytes, p.recovers ? "" : "  FAILS");
    }

    std::size_t errors = 0;
    for (const Finding& f : report.findings) {
        errors += f.severity == Severity::error ? 1 : 0;
    }
    if (!report.findings.empty()) {
        out += std::format("  findings    {}\n", report.findings.size());
        for (const Finding& f : report.findings) {
            out += std::format("    {:<7} {}{}: {}\n", to_string(f.severity), f.path,
                               f.position ? std::format(" @{}", *f.position) : std::string(),
                               f.message);
        }
    }
    for (const std::string& note : report.notes) {
        out += "  note        " + note + "\n";
    }
    out += report.clean() ? "  result      clean\n"
                          : std::format("  result      {} errors, {} warnings\n", errors,
                                        report.findings.size() - errors);
    return out;
}

std::string render_json(const VerifyReport& report) {
    std::string out;
    JsonWriter w(out);
    std::uint64_t errors = 0;
    for (const Finding& f : report.findings) {
        errors += f.severity == Severity::error ? 1 : 0;
    }
    w.begin_object();
    w.key("schema_version").number(std::uint64_t{1});
    w.key("tool").string("rivet-admin verify");
    w.key("data_dir").string(report.data_dir.string());
    w.key("locked").boolean(report.locked);
    w.key("clean").boolean(report.clean());
    w.key("summary").begin_object();
    w.key("errors").number(errors);
    w.key("warnings").number(report.findings.size() - errors);
    w.end_object();
    w.key("catalog").begin_object();
    w.key("usable").boolean(report.catalog_usable);
    w.key("snapshot_applied_offset");
    if (report.snapshot_present) {
        w.number(report.snapshot_applied_offset);
    } else {
        w.null();
    }
    w.key("metadata_log_start_offset").number(report.metadata_log_start);
    w.key("metadata_log_end_offset").number(report.metadata_log_end);
    w.key("entries_replayed").number(report.entries_replayed);
    w.key("incarnation").number(report.incarnation);
    w.key("topics").number(std::uint64_t{report.topics});
    w.end_object();
    w.key("partitions").begin_array();
    for (const PartitionSummary& p : report.partitions) {
        w.begin_object();
        w.key("topic").string(p.topic);
        w.key("topic_id").number(p.topic_id);
        w.key("partition").number(std::uint64_t{p.partition});
        w.key("segments").number(std::uint64_t{p.segments});
        w.key("log_start_offset").number(p.log_start_offset);
        w.key("log_end_offset").number(p.log_end_offset);
        w.key("records").number(p.records);
        w.key("bytes").number(p.bytes);
        w.key("recovers").boolean(p.recovers);
        w.end_object();
    }
    w.end_array();
    w.key("findings").begin_array();
    for (const Finding& f : report.findings) {
        w.begin_object();
        w.key("severity").string(to_string(f.severity));
        w.key("path").string(f.path);
        w.key("position");
        if (f.position) {
            w.number(*f.position);
        } else {
            w.null();
        }
        w.key("message").string(f.message);
        w.end_object();
    }
    w.end_array();
    w.key("notes").begin_array();
    for (const std::string& note : report.notes) {
        w.string(note);
    }
    w.end_array();
    w.end_object();
    out.push_back('\n');
    return out;
}

}  // namespace rivet::operations
