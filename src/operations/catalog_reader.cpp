#include "operations/catalog_reader.hpp"

#include <format>

#include "base/try.hpp"
#include "catalog/data_directory.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;

constexpr std::uint64_t kMaxSnapshotBytes = 1ULL << 30U;

}  // namespace

Result<std::unique_ptr<io::FileLock>> open_data_directory(io::FileSystem& fs, const fs::path& root,
                                                          bool take_lock) {
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(root));
    if (!exists) {
        return make_error(ErrorCode::not_found, "{} does not exist", root.string());
    }
    const fs::path format = root / "FORMAT";
    RIVET_ASSIGN_OR_RETURN(const bool has_format, fs.exists(format));
    if (!has_format) {
        return make_error(ErrorCode::not_found,
                          "{} is not a Rivet data directory (no FORMAT marker)", root.string());
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes marker, io::read_file(fs, format, 256));
    if (as_string_view(marker) != catalog::kFormatMarker) {
        return make_error(ErrorCode::unsupported_format,
                          "{} has data directory format '{}'; this build reads '{}'", root.string(),
                          as_string_view(marker), catalog::kFormatMarker);
    }
    if (!take_lock) {
        return std::unique_ptr<io::FileLock>();
    }
    // A shared lock excludes rivetd's exclusive one without writing LOCK, and
    // lets several read-only tools run at once. A directory without LOCK has
    // never been opened by rivetd (a fresh restore, for example): there is
    // nothing to lock.
    RIVET_ASSIGN_OR_RETURN(const bool has_lock_file, fs.exists(root / "LOCK"));
    if (!has_lock_file) {
        return std::unique_ptr<io::FileLock>();
    }
    auto lock = fs.lock_shared(root / "LOCK");
    if (!lock.ok()) {
        if (lock.code() == ErrorCode::unavailable) {
            return make_error(ErrorCode::unavailable,
                              "{}; stop rivetd first (or, for verify and export only, pass "
                              "--no-lock to read a live directory, accepting that it may change "
                              "while it is read)",
                              lock.error().message());
        }
        return std::move(lock).error();
    }
    return std::move(lock).value();
}

Result<CatalogView> read_catalog(io::FileSystem& fs, const fs::path& root,
                                 std::vector<Finding>& findings) {
    CatalogView view;
    const auto fatal = [&](std::string path, std::string message,
                           std::optional<std::uint64_t> position = std::nullopt) {
        findings.push_back({Severity::error, std::move(path),
                            std::move(message) + "; rivetd would refuse to start", position});
        view.usable = false;
    };

    const fs::path snapshot = root / "meta" / "snapshot";
    RIVET_ASSIGN_OR_RETURN(view.snapshot_present, fs.exists(snapshot));
    if (view.snapshot_present) {
        RIVET_ASSIGN_OR_RETURN(const Bytes raw, io::read_file(fs, snapshot, kMaxSnapshotBytes));
        Result<catalog::Snapshot> decoded = catalog::decode_snapshot(raw);
        if (!decoded.ok()) {
            fatal("meta/snapshot", "snapshot cannot be used: " + decoded.error().message());
            return view;
        }
        view.state = std::move(decoded->state);
        view.snapshot_applied_offset = decoded->applied_offset;
    }

    const std::uint64_t applied = view.snapshot_applied_offset;
    const BatchVisitor replay = [&](std::uint64_t, const record::BatchHeader& header,
                                    ByteSpan batch) -> Result<bool> {
        record::RecordIterator records(batch, header);
        for (;;) {
            RIVET_ASSIGN_OR_RETURN(const auto rec, records.next());
            if (!rec) {
                return true;
            }
            if (rec->offset < applied) {
                continue;
            }
            Result<catalog::MetadataEntry> entry = catalog::decode_entry(rec->value);
            if (!entry.ok()) {
                fatal("meta/log", std::format("metadata log offset {}: {}{}", rec->offset,
                                              entry.error().message(),
                                              entry.code() == ErrorCode::unsupported_format
                                                  ? " (written by a newer server?)"
                                                  : ""));
                return false;
            }
            if (Status applied_ok = catalog::apply_entry(view.state, *entry); !applied_ok.ok()) {
                fatal("meta/log", std::format("metadata log offset {} is inconsistent: {}",
                                              rec->offset, applied_ok.error().message()));
                return false;
            }
            ++view.entries_replayed;
        }
    };
    RIVET_ASSIGN_OR_RETURN(view.metadata_log,
                           scan_partition(fs, root, "meta/log", {}, findings, &replay));
    if (!view.metadata_log.recovers) {
        view.usable = false;
        findings.push_back({Severity::error, "meta/log",
                            "the metadata log is damaged; rivetd would refuse to start"});
    } else if (view.metadata_log.log_start_offset > applied) {
        fatal("meta/log", std::format("metadata log starts at {} but the snapshot covers only up "
                                      "to {}",
                                      view.metadata_log.log_start_offset, applied));
    } else if (applied > view.metadata_log.log_end_offset && view.usable) {
        fatal("meta/snapshot",
              std::format("snapshot covers offset {} beyond the metadata log end {}", applied,
                          view.metadata_log.log_end_offset));
    }
    return view;
}

}  // namespace rivet::operations
