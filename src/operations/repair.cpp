#include "operations/repair.hpp"

#include <algorithm>
#include <format>
#include <memory>
#include <string_view>

#include "base/try.hpp"
#include "catalog/topic.hpp"
#include "operations/catalog_reader.hpp"
#include "operations/json_writer.hpp"
#include "storage/segment.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using storage::PartitionRepairPlan;
using storage::RepairAction;
using storage::RepairStep;

// True if `inner` is `outer` or lies below it, comparing normalised
// absolute paths component by component.
bool is_within(const fs::path& inner, const fs::path& outer) {
    const fs::path a = fs::weakly_canonical(fs::absolute(inner));
    const fs::path b = fs::weakly_canonical(fs::absolute(outer));
    auto ai = a.begin();
    for (auto bi = b.begin(); bi != b.end(); ++bi, ++ai) {
        if (bi->empty()) {
            continue;  // trailing separator
        }
        if (ai == a.end() || *ai != *bi) {
            return false;
        }
    }
    return true;
}

// "1 range", "2 ranges".
std::string count_of(std::uint64_t n, std::string_view singular, std::string_view plural) {
    return std::format("{} {}", n, n == 1 ? singular : plural);
}

bool has_anything(const PartitionRepairPlan& plan) {
    return plan.needed() || !plan.unrepairable.empty() || !plan.notes.empty();
}

// Takes the lock the way the mode requires: shared to plan (excludes rivetd,
// admits other read-only tools), exclusive to apply (excludes everything).
Result<std::unique_ptr<io::FileLock>> lock_for(io::FileSystem& fs, const fs::path& root,
                                               bool apply) {
    // Validates FORMAT and, for planning, takes the shared lock.
    RIVET_ASSIGN_OR_RETURN(auto shared, open_data_directory(fs, root, !apply));
    if (!apply) {
        return shared;
    }
    auto lock = fs.lock_exclusive(root / "LOCK");
    if (!lock.ok()) {
        if (lock.code() == ErrorCode::unavailable) {
            return make_error(ErrorCode::unavailable,
                              "{}; stop rivetd (and any other rivet-admin) before repairing",
                              lock.error().message());
        }
        return std::move(lock).error();
    }
    return std::move(lock).value();
}

void write_step(JsonWriter& w, const RepairStep& step) {
    w.begin_object();
    w.key("action").string(storage::to_string(step.action));
    w.key("description").string(storage::describe(step));
    w.key("source").string(storage::segment_file_name(step.source));
    w.key("target").string(storage::segment_file_name(step.target));
    w.key("begin").number(step.bytes.begin);
    w.key("end").number(step.bytes.end);
    w.key("follows_gap").boolean(step.header.follows_gap());
    w.end_object();
}

void write_strings(JsonWriter& w, std::string_view key, const std::vector<std::string>& items) {
    w.key(key).begin_array();
    for (const std::string& s : items) {
        w.string(s);
    }
    w.end_array();
}

}  // namespace

bool RepairReport::clean() const noexcept {
    if (!catalog_usable) {
        return false;
    }
    return std::all_of(partitions.begin(), partitions.end(), [&](const PartitionRepair& p) {
        return p.plan.unrepairable.empty() && p.error.empty()
               && (!p.plan.needed() || p.outcome.has_value());
    });
}

std::size_t RepairReport::needing_repair() const noexcept {
    return static_cast<std::size_t>(
        std::count_if(partitions.begin(), partitions.end(),
                      [](const PartitionRepair& p) { return p.plan.needed() && !p.outcome; }));
}

std::size_t RepairReport::unrepairable() const noexcept {
    return static_cast<std::size_t>(
        std::count_if(partitions.begin(), partitions.end(),
                      [](const PartitionRepair& p) { return !p.plan.unrepairable.empty(); }));
}

std::uint64_t RepairReport::lost_offsets() const noexcept {
    std::uint64_t total = 0;
    for (const PartitionRepair& p : partitions) {
        total += p.plan.lost_offsets();
    }
    return total;
}

Result<RepairReport> repair_data_directory(io::FileSystem& fs, const fs::path& root,
                                           const RepairOptions& options) {
    RepairReport report{.data_dir = root, .apply = options.apply};
    if (options.apply) {
        if (options.quarantine.empty()) {
            return make_error(ErrorCode::invalid_argument,
                              "repair --apply needs --quarantine DIR for the removed bytes");
        }
        report.quarantine = fs::absolute(options.quarantine).lexically_normal();
        if (is_within(report.quarantine, root)) {
            return make_error(ErrorCode::invalid_argument,
                              "the quarantine directory {} is inside the data directory; choose "
                              "one outside it, preferably on another device",
                              report.quarantine.string());
        }
    }
    RIVET_ASSIGN_OR_RETURN(const auto lock, lock_for(fs, root, options.apply));
    (void)lock;  // held until the report is complete

    RIVET_ASSIGN_OR_RETURN(const CatalogView catalog,
                           read_catalog(fs, root, report.catalog_findings));
    if (!catalog.usable) {
        // Without a trustworthy topic list there is no safe set of
        // partitions to change. The catalog is restored from a backup.
        report.catalog_usable = false;
        return report;
    }

    for (const auto& [id, topic] : catalog.state.topics) {
        if (topic.state == catalog::TopicState::deleting) {
            report.notes.push_back(
                std::format("topic '{}' (id {}) is being deleted; startup completes the deletion",
                            topic.name, id));
            continue;
        }
        for (std::uint32_t p = 0; p < topic.partitions; ++p) {
            const fs::path rel = fs::path("topics") / std::to_string(id) / std::to_string(p);
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(root / rel));
            ++report.partitions_checked;
            if (!exists) {
                PartitionRepair missing{.topic = topic.name,
                                        .topic_id = id,
                                        .partition = p,
                                        .path = rel.generic_string(),
                                        .plan = {}};
                missing.plan.unrepairable.emplace_back(
                    "the partition directory is missing; restore it from a backup");
                report.partitions.push_back(std::move(missing));
                continue;
            }
            RIVET_ASSIGN_OR_RETURN(PartitionRepairPlan plan,
                                   storage::plan_partition_repair(fs, root / rel));
            if (!has_anything(plan)) {
                continue;
            }
            report.partitions.push_back(PartitionRepair{.topic = topic.name,
                                                        .topic_id = id,
                                                        .partition = p,
                                                        .path = rel.generic_string(),
                                                        .plan = std::move(plan)});
        }
    }

    if (!options.apply) {
        return report;
    }
    for (PartitionRepair& p : report.partitions) {
        if (!p.plan.needed() || !p.plan.unrepairable.empty()) {
            continue;
        }
        fs::path quarantine =
            report.quarantine / std::to_string(p.topic_id) / std::to_string(p.partition);
        if (p.plan.interrupted && p.plan.quarantine != quarantine) {
            // An interrupted repair continues where it started: its earlier
            // steps already wrote there.
            p.plan.notes.push_back(std::format(
                "continuing with the quarantine directory the interrupted repair recorded: {}",
                p.plan.quarantine.string()));
            quarantine = p.plan.quarantine;
        }
        Result<storage::RepairOutcome> outcome =
            storage::apply_partition_repair(fs, root / p.path, p.plan, quarantine);
        if (outcome.ok()) {
            p.outcome = *outcome;
        } else {
            p.error = outcome.error().to_string();
        }
    }
    return report;
}

std::string render_text(const RepairReport& report) {
    std::string out;
    const auto line = [&](const std::string& s) {
        out += s;
        out += '\n';
    };
    line(std::format("rivet-admin repair{} {}: {}", report.apply ? " --apply" : "",
                     report.data_dir.string(),
                     report.apply ? "quarantine " + report.quarantine.string()
                                  : std::string("plan only; nothing was changed")));
    if (!report.catalog_usable) {
        line(
            "  the catalog cannot be read, so no partition was examined; restore the data "
            "directory from a backup:");
        for (const Finding& f : report.catalog_findings) {
            line(std::format("    {} {}: {}", to_string(f.severity), f.path, f.message));
        }
    }
    for (const PartitionRepair& p : report.partitions) {
        const PartitionRepairPlan& plan = p.plan;
        std::string status;
        if (!plan.unrepairable.empty()) {
            status = "cannot be repaired; restore it from a backup";
        } else if (!p.error.empty()) {
            status = "repair FAILED: " + p.error;
        } else if (p.outcome) {
            status = std::format("repaired: {} run ({} already done), {} quarantined, {} removed",
                                 count_of(p.outcome->steps_run, "step", "steps"),
                                 p.outcome->steps_already_done,
                                 count_of(p.outcome->bytes_quarantined, "byte", "bytes"),
                                 count_of(plan.lost_offsets(), "offset", "offsets"));
        } else if (plan.interrupted) {
            status = std::format("an interrupted repair is pending ({} steps recorded)",
                                 plan.steps.size());
        } else if (plan.needed()) {
            status = std::format(
                "needs repair: {}, {} would be lost",
                count_of(plan.damage.size(), "damaged byte range", "damaged byte ranges"),
                count_of(plan.lost_offsets(), "offset", "offsets"));
        } else {
            status = "nothing to repair";
        }
        line(std::format("  topic '{}' (id {}) partition {} ({}): {}", p.topic, p.topic_id,
                         p.partition, p.path, status));
        for (const std::string& u : plan.unrepairable) {
            line("    problem  " + u);
        }
        for (const storage::RepairDamage& d : plan.damage) {
            line(std::format("    damage   {} bytes [{}, {}): {}",
                             storage::segment_file_name(d.segment), d.bytes.begin, d.bytes.end,
                             d.reason));
        }
        for (const storage::RepairGap& g : plan.gaps) {
            line(std::format("    gap      offsets [{}, {}) will not exist: {}", g.begin, g.end,
                             g.reason));
        }
        if (plan.log_start_after != plan.log_start_before) {
            line(std::format("    start    the log start offset moves from {} to {}",
                             plan.log_start_before, plan.log_start_after));
        }
        if (!p.outcome) {
            for (std::size_t i = 0; i < plan.steps.size(); ++i) {
                line(std::format("    step {:>2}  {}", i + 1, storage::describe(plan.steps[i])));
            }
        }
        for (const std::string& n : plan.notes) {
            line("    note     " + n);
        }
    }
    for (const std::string& n : report.notes) {
        line("  note " + n);
    }
    const std::size_t needing = report.needing_repair();
    line(std::format("summary: {} checked, {} {} repair, {} cannot be repaired, {} {}",
                     count_of(report.partitions_checked, "partition", "partitions"), needing,
                     report.apply ? (needing == 1 ? "still needs" : "still need")
                                  : (needing == 1 ? "needs" : "need"),
                     report.unrepairable(), count_of(report.lost_offsets(), "offset", "offsets"),
                     report.apply ? "removed" : "would be lost"));
    if (!report.apply && report.needing_repair() > 0) {
        line(
            "to carry out the plan: stop rivetd, then run rivet-admin repair --apply "
            "--quarantine DIR "
            + report.data_dir.string()
            + " (DIR outside the data directory, preferably on another device)");
    }
    return out;
}

std::string render_json(const RepairReport& report) {
    std::string out;
    JsonWriter w(out);
    w.begin_object();
    w.key("schema_version").number(std::uint64_t{1});
    w.key("tool").string("rivet-admin repair");
    w.key("data_dir").string(report.data_dir.string());
    w.key("applied").boolean(report.apply);
    w.key("quarantine");
    if (report.apply) {
        w.string(report.quarantine.string());
    } else {
        w.null();
    }
    w.key("clean").boolean(report.clean());
    w.key("catalog_usable").boolean(report.catalog_usable);
    w.key("summary").begin_object();
    w.key("partitions_checked").number(std::uint64_t{report.partitions_checked});
    w.key("needing_repair").number(std::uint64_t{report.needing_repair()});
    w.key("unrepairable").number(std::uint64_t{report.unrepairable()});
    w.key("lost_offsets").number(report.lost_offsets());
    w.end_object();
    w.key("partitions").begin_array();
    for (const PartitionRepair& p : report.partitions) {
        const PartitionRepairPlan& plan = p.plan;
        w.begin_object();
        w.key("topic").string(p.topic);
        w.key("topic_id").number(p.topic_id);
        w.key("partition").number(std::uint64_t{p.partition});
        w.key("path").string(p.path);
        w.key("interrupted").boolean(plan.interrupted);
        w.key("needed").boolean(plan.needed());
        w.key("lost_offsets").number(plan.lost_offsets());
        w.key("log_start_before").number(plan.log_start_before);
        w.key("log_start_after").number(plan.log_start_after);
        w.key("log_end").number(plan.log_end);
        w.key("damage").begin_array();
        for (const storage::RepairDamage& d : plan.damage) {
            w.begin_object();
            w.key("segment").string(storage::segment_file_name(d.segment));
            w.key("begin").number(d.bytes.begin);
            w.key("end").number(d.bytes.end);
            w.key("reason").string(d.reason);
            w.end_object();
        }
        w.end_array();
        w.key("gaps").begin_array();
        for (const storage::RepairGap& g : plan.gaps) {
            w.begin_object();
            w.key("begin").number(g.begin);
            w.key("end").number(g.end);
            w.key("reason").string(g.reason);
            w.end_object();
        }
        w.end_array();
        w.key("steps").begin_array();
        for (const RepairStep& step : plan.steps) {
            write_step(w, step);
        }
        w.end_array();
        write_strings(w, "unrepairable", plan.unrepairable);
        write_strings(w, "notes", plan.notes);
        w.key("outcome");
        if (p.outcome) {
            w.begin_object();
            w.key("steps_run").number(std::uint64_t{p.outcome->steps_run});
            w.key("steps_already_done").number(std::uint64_t{p.outcome->steps_already_done});
            w.key("bytes_quarantined").number(p.outcome->bytes_quarantined);
            w.key("bytes_copied").number(p.outcome->bytes_copied);
            w.end_object();
        } else {
            w.null();
        }
        w.key("error");
        if (p.error.empty()) {
            w.null();
        } else {
            w.string(p.error);
        }
        w.end_object();
    }
    w.end_array();
    w.key("catalog_findings").begin_array();
    for (const Finding& f : report.catalog_findings) {
        w.begin_object();
        w.key("severity").string(to_string(f.severity));
        w.key("path").string(f.path);
        w.key("message").string(f.message);
        w.end_object();
    }
    w.end_array();
    write_strings(w, "notes", report.notes);
    w.end_object();
    out += '\n';
    return out;
}

}  // namespace rivet::operations
