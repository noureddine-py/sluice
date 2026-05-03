// rivet-admin: offline inspection, export, backup, restore and repair of a
// Rivet data directory (docs/operations/rivet-admin.md).
//
//   rivet-admin verify [--json] [--no-lock] DATA_DIR
//   rivet-admin export --topic NAME [--partition N] [--from OFFSET] [--to OFFSET]
//                      [--no-lock] DATA_DIR
//   rivet-admin backup DATA_DIR DEST
//   rivet-admin backup --verify BACKUP
//   rivet-admin restore BACKUP TARGET
//   rivet-admin repair [--json] DATA_DIR
//   rivet-admin repair --apply --quarantine DIR [--json] DATA_DIR
//   rivet-admin inspect [--json] [--no-lock] [--as KIND] [--records] [--preview BYTES]
//                       [--limit N] [--around POSITION] [--context BYTES] PATH
//   rivet-admin info [--json] [--no-lock] [--scan-batches] DATA_DIR
//
// Exit codes: 0 success (verify: no findings; repair: nothing left to do);
// 1 the data directory or backup has findings, or an operation was refused
// because of them (repair: a plan awaits --apply, or damage cannot be
// repaired; inspect: the file is damaged or disagrees with what it
// describes; info: a format version present that this build cannot read);
// 2 usage
// error; 3 cannot open or operate (missing, not a data directory,
// unsupported format, locked by rivetd, destination exists, I/O error).

#include <charconv>
#include <cstdio>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "base/clock.hpp"
#include "io/file_system.hpp"
#include "operations/backup.hpp"
#include "operations/info.hpp"
#include "operations/inspect.hpp"
#include "operations/record_export.hpp"
#include "operations/repair.hpp"
#include "operations/verify.hpp"

namespace {

namespace ops = rivet::operations;

constexpr int kExitOk = 0;
constexpr int kExitFindings = 1;
constexpr int kExitUsage = 2;
constexpr int kExitCannotOperate = 3;

constexpr std::string_view kUsage =
    "usage: rivet-admin verify [--json] [--no-lock] DATA_DIR\n"
    "       rivet-admin export --topic NAME [--partition N] [--from OFFSET] [--to OFFSET]\n"
    "                          [--no-lock] DATA_DIR\n"
    "       rivet-admin backup DATA_DIR DEST\n"
    "       rivet-admin backup --verify BACKUP\n"
    "       rivet-admin restore BACKUP TARGET\n"
    "       rivet-admin repair [--json] DATA_DIR\n"
    "       rivet-admin repair --apply --quarantine DIR [--json] DATA_DIR\n"
    "       rivet-admin inspect [--json] [--no-lock] [--as KIND] [--records] [--preview BYTES]\n"
    "                           [--limit N] [--around POSITION] [--context BYTES] PATH\n"
    "       rivet-admin info [--json] [--no-lock] [--scan-batches] DATA_DIR\n"
    "       rivet-admin --version\n"
    "\n"
    "exit codes: 0 ok, 1 findings, 2 usage, 3 cannot open or operate\n";

int usage_error(std::string_view why) {
    (void)std::fprintf(stderr, "rivet-admin: %.*s\n%.*s", static_cast<int>(why.size()), why.data(),
                       static_cast<int>(kUsage.size()), kUsage.data());
    return kExitUsage;
}

int cannot_operate(const rivet::Error& error) {
    (void)std::fprintf(stderr, "rivet-admin: %s\n", error.to_string().c_str());
    return kExitCannotOperate;
}

void print(std::FILE* out, std::string_view text) {
    (void)std::fwrite(text.data(), 1, text.size(), out);
}

void print_findings(std::FILE* out, const std::vector<ops::Finding>& findings) {
    for (const ops::Finding& f : findings) {
        (void)std::fprintf(out, "  %-7s %s%s: %s\n",
                           std::string(ops::to_string(f.severity)).c_str(), f.path.c_str(),
                           f.position ? (" @" + std::to_string(*f.position)).c_str() : "",
                           f.message.c_str());
    }
}

// Command-line arguments after the command name: flags, options taking a
// value (--name VALUE or --name=VALUE) and positionals. Every option may
// appear once; anything unknown is a usage error.
struct Arguments {
    std::set<std::string, std::less<>> flags;
    std::map<std::string, std::string, std::less<>> options;
    std::vector<std::string> positionals;
};

std::optional<Arguments> parse(const std::vector<std::string_view>& args,
                               const std::set<std::string_view>& flag_names,
                               const std::set<std::string_view>& option_names, std::string& error) {
    Arguments out;
    for (std::size_t i = 0; i < args.size(); ++i) {
        std::string_view arg = args[i];
        if (!arg.starts_with("--")) {
            out.positionals.emplace_back(arg);
            continue;
        }
        std::optional<std::string_view> inline_value;
        if (const auto eq = arg.find('='); eq != std::string_view::npos) {
            inline_value = arg.substr(eq + 1);
            arg = arg.substr(0, eq);
        }
        if (flag_names.contains(arg) && !inline_value) {
            if (!out.flags.emplace(arg).second) {
                error = std::string(arg) + " given twice";
                return std::nullopt;
            }
        } else if (option_names.contains(arg)) {
            std::string_view value;
            if (inline_value) {
                value = *inline_value;
            } else if (i + 1 < args.size()) {
                value = args[++i];
            } else {
                error = std::string(arg) + " needs a value";
                return std::nullopt;
            }
            if (!out.options.emplace(arg, value).second) {
                error = std::string(arg) + " given twice";
                return std::nullopt;
            }
        } else {
            error = "unknown option " + std::string(args[i]);
            return std::nullopt;
        }
    }
    return out;
}

template <typename T>
std::optional<T> parse_number(std::string_view s) {
    T v{};
    const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc() || end != s.data() + s.size() || s.empty()) {
        return std::nullopt;
    }
    return v;
}

int run_verify(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {"--json", "--no-lock"}, {}, error);
    if (!a) {
        return usage_error(error);
    }
    if (a->positionals.size() != 1) {
        return usage_error("verify takes one DATA_DIR");
    }
    const auto report =
        ops::verify_data_directory(rivet::io::posix_file_system(), a->positionals[0],
                                   {.take_lock = !a->flags.contains("--no-lock")});
    if (!report.ok()) {
        return cannot_operate(report.error());
    }
    print(stdout,
          a->flags.contains("--json") ? ops::render_json(*report) : ops::render_text(*report));
    return report->clean() ? kExitOk : kExitFindings;
}

int run_export(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {"--no-lock"}, {"--topic", "--partition", "--from", "--to"}, error);
    if (!a) {
        return usage_error(error);
    }
    if (a->positionals.size() != 1) {
        return usage_error("export takes one DATA_DIR");
    }
    ops::ExportRequest request{.take_lock = !a->flags.contains("--no-lock")};
    if (const auto it = a->options.find("--topic"); it != a->options.end()) {
        request.topic = it->second;
    } else {
        return usage_error("export needs --topic");
    }
    if (const auto it = a->options.find("--partition"); it != a->options.end()) {
        request.partition = parse_number<std::uint32_t>(it->second);
        if (!request.partition) {
            return usage_error("--partition takes a partition index");
        }
    }
    if (const auto it = a->options.find("--from"); it != a->options.end()) {
        const auto from = parse_number<std::uint64_t>(it->second);
        if (!from) {
            return usage_error("--from takes an offset");
        }
        request.from_offset = *from;
    }
    if (const auto it = a->options.find("--to"); it != a->options.end()) {
        request.to_offset = parse_number<std::uint64_t>(it->second);
        if (!request.to_offset) {
            return usage_error("--to takes an offset");
        }
    }
    const auto summary = ops::export_records(rivet::io::posix_file_system(), a->positionals[0],
                                             request, [](std::string_view line) {
                                                 print(stdout, line);
                                                 (void)std::fputc('\n', stdout);
                                             });
    if (!summary.ok()) {
        return summary.code() == rivet::ErrorCode::invalid_argument
                   ? usage_error(summary.error().message())
                   : cannot_operate(summary.error());
    }
    (void)std::fflush(stdout);
    (void)std::fprintf(stderr, "rivet-admin: exported %llu records\n",
                       static_cast<unsigned long long>(summary->records));
    if (!summary->findings.empty()) {
        (void)std::fprintf(stderr, "rivet-admin: the data is damaged; export stopped at:\n");
        print_findings(stderr, summary->findings);
        return kExitFindings;
    }
    return kExitOk;
}

int run_backup(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {"--verify"}, {}, error);
    if (!a) {
        return usage_error(error);
    }
    rivet::io::FileSystem& fs = rivet::io::posix_file_system();
    if (a->flags.contains("--verify")) {
        if (a->positionals.size() != 1) {
            return usage_error("backup --verify takes one BACKUP");
        }
        const auto check = ops::verify_backup(fs, a->positionals[0]);
        if (!check.ok()) {
            return cannot_operate(check.error());
        }
        (void)std::printf("rivet-admin backup --verify %s: %llu files, %llu bytes checked\n",
                          a->positionals[0].c_str(),
                          static_cast<unsigned long long>(check->files_checked),
                          static_cast<unsigned long long>(check->bytes_checked));
        print_findings(stdout, check->findings);
        (void)std::printf("  result: %s\n", check->ok() ? "intact" : "DAMAGED");
        return check->ok() && check->findings.empty() ? kExitOk : kExitFindings;
    }
    if (a->positionals.size() != 2) {
        return usage_error("backup takes DATA_DIR and DEST");
    }
    const auto outcome =
        ops::backup_data_directory(fs, a->positionals[0], a->positionals[1], rivet::system_clock());
    if (!outcome.ok()) {
        return cannot_operate(outcome.error());
    }
    if (!outcome->completed) {
        (void)std::fprintf(stderr,
                           "rivet-admin: refusing to back up %s: startup would refuse or fail "
                           "part of it; run rivet-admin verify\n",
                           a->positionals[0].c_str());
        print_findings(stderr, outcome->findings);
        return kExitFindings;
    }
    const ops::Manifest& m = outcome->manifest;
    (void)std::printf(
        "rivet-admin backup %s -> %s: %zu files, %llu bytes, %zu topics, %zu "
        "partitions, metadata log offsets %llu..%llu\n",
        a->positionals[0].c_str(), a->positionals[1].c_str(), m.files.size(),
        static_cast<unsigned long long>(outcome->bytes), m.topics.size(), m.partitions.size(),
        static_cast<unsigned long long>(m.metadata_log_start),
        static_cast<unsigned long long>(m.metadata_log_end));
    return kExitOk;
}

int run_restore(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {}, {}, error);
    if (!a) {
        return usage_error(error);
    }
    if (a->positionals.size() != 2) {
        return usage_error("restore takes BACKUP and TARGET");
    }
    const auto outcome =
        ops::restore_backup(rivet::io::posix_file_system(), a->positionals[0], a->positionals[1]);
    if (!outcome.ok()) {
        return cannot_operate(outcome.error());
    }
    if (!outcome->completed) {
        (void)std::fprintf(stderr,
                           "rivet-admin: refusing to restore: %s failed verification; nothing "
                           "was restored\n",
                           a->positionals[0].c_str());
        print_findings(stderr, outcome->check.findings);
        return kExitFindings;
    }
    (void)std::printf("rivet-admin restore %s -> %s: %llu files, %llu bytes restored\n",
                      a->positionals[0].c_str(), a->positionals[1].c_str(),
                      static_cast<unsigned long long>(outcome->check.files_checked),
                      static_cast<unsigned long long>(outcome->check.bytes_checked));
    return kExitOk;
}

int run_repair(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {"--apply", "--json"}, {"--quarantine"}, error);
    if (!a) {
        return usage_error(error);
    }
    if (a->positionals.size() != 1) {
        return usage_error("repair takes one DATA_DIR");
    }
    ops::RepairOptions options{.apply = a->flags.contains("--apply")};
    if (const auto it = a->options.find("--quarantine"); it != a->options.end()) {
        if (!options.apply) {
            return usage_error("--quarantine is only used with --apply");
        }
        options.quarantine = it->second;
    } else if (options.apply) {
        return usage_error("repair --apply needs --quarantine DIR for the removed bytes");
    }
    const auto report =
        ops::repair_data_directory(rivet::io::posix_file_system(), a->positionals[0], options);
    if (!report.ok()) {
        return report.code() == rivet::ErrorCode::invalid_argument
                   ? usage_error(report.error().message())
                   : cannot_operate(report.error());
    }
    print(stdout,
          a->flags.contains("--json") ? ops::render_json(*report) : ops::render_text(*report));
    return report->clean() ? kExitOk : kExitFindings;
}

int run_inspect(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {"--json", "--no-lock", "--records"},
                         {"--as", "--preview", "--limit", "--around", "--context"}, error);
    if (!a) {
        return usage_error(error);
    }
    if (a->positionals.size() != 1) {
        return usage_error("inspect takes one PATH");
    }
    ops::InspectOptions options{.take_lock = !a->flags.contains("--no-lock"),
                                .records = a->flags.contains("--records")};
    if (const auto it = a->options.find("--as"); it != a->options.end()) {
        options.kind = ops::parse_inspect_kind(it->second);
        if (!options.kind) {
            return usage_error(
                "--as takes segment, index, checkpoint, repair-intent, snapshot, "
                "metadata-log or format");
        }
    }
    const auto size_option = [&](std::string_view name, std::size_t& out) {
        if (const auto it = a->options.find(name); it != a->options.end()) {
            const auto v = parse_number<std::size_t>(it->second);
            if (!v) {
                return false;
            }
            out = *v;
        }
        return true;
    };
    if (!size_option("--preview", options.preview_bytes)) {
        return usage_error("--preview takes a number of bytes");
    }
    if (!size_option("--limit", options.limit)) {
        return usage_error("--limit takes a number");
    }
    if (!size_option("--context", options.context_bytes)) {
        return usage_error("--context takes a number of bytes");
    }
    if (const auto it = a->options.find("--around"); it != a->options.end()) {
        options.around = parse_number<std::uint64_t>(it->second);
        if (!options.around) {
            return usage_error("--around takes a byte position");
        }
    }
    const auto report =
        ops::inspect_path(rivet::io::posix_file_system(), a->positionals[0], options);
    if (!report.ok()) {
        return report.code() == rivet::ErrorCode::invalid_argument
                   ? usage_error(report.error().message())
                   : cannot_operate(report.error());
    }
    print(stdout,
          a->flags.contains("--json") ? ops::render_json(*report) : ops::render_text(*report));
    return report->clean() ? kExitOk : kExitFindings;
}

int run_info(const std::vector<std::string_view>& args) {
    std::string error;
    const auto a = parse(args, {"--json", "--no-lock", "--scan-batches"}, {}, error);
    if (!a) {
        return usage_error(error);
    }
    if (a->positionals.size() != 1) {
        return usage_error("info takes one DATA_DIR");
    }
    const auto report =
        ops::describe_data_directory(rivet::io::posix_file_system(), a->positionals[0],
                                     {.take_lock = !a->flags.contains("--no-lock"),
                                      .scan_batches = a->flags.contains("--scan-batches")});
    if (!report.ok()) {
        return cannot_operate(report.error());
    }
    print(stdout, a->flags.contains("--json") ? ops::render_json(*report, RIVET_VERSION)
                                              : ops::render_text(*report, RIVET_VERSION));
    return report->compatible() ? kExitOk : kExitFindings;
}

}  // namespace

int main(int argc, char** argv) {
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    if (args.empty()) {
        return usage_error("missing command");
    }
    const std::string_view command = args.front();
    const std::vector<std::string_view> rest(args.begin() + 1, args.end());
    if (command == "--help" || command == "-h") {
        print(stdout, kUsage);
        return kExitOk;
    }
    if (command == "--version") {
        (void)std::printf("rivet-admin %s\n", RIVET_VERSION);
        return kExitOk;
    }
    if (command == "verify") {
        return run_verify(rest);
    }
    if (command == "export") {
        return run_export(rest);
    }
    if (command == "backup") {
        return run_backup(rest);
    }
    if (command == "restore") {
        return run_restore(rest);
    }
    if (command == "repair") {
        return run_repair(rest);
    }
    if (command == "inspect") {
        return run_inspect(rest);
    }
    if (command == "info") {
        return run_info(rest);
    }
    return usage_error("unknown command " + std::string(command));
}
