#pragma once

// rivet-admin backup and restore (docs/operations/backup-and-restore.md).
//
// Backup is offline in 0.1: it holds a shared lock on the data directory's
// LOCK, so rivetd is not running and nothing changes while files are copied. The boundary is
// the state startup would recover: FORMAT, the catalog snapshot, the
// metadata log and every partition of every active topic, each segment cut
// at the end recovery keeps (a torn tail is left out). Indexes are derived:
// one is copied only if it validates against its segment, otherwise startup
// rebuilds it. Topics being deleted are not
// copied; the restored server finishes their deletion as the original
// would. Every file is synced before the manifest is written, atomically and
// last, so a backup without MANIFEST is incomplete by construction.
//
// Restore checks the whole backup first, copies it into
// "<target>.restoring-<random>", renames that to <target>, and writes FORMAT
// last: until then nothing at either path opens as a data directory.

#include <filesystem>
#include <optional>
#include <vector>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "io/file_system.hpp"
#include "operations/log_reader.hpp"
#include "operations/manifest.hpp"

namespace rivet::operations {

struct BackupOutcome {
    bool completed = false;  // false: refused because the source is damaged (see findings)
    Manifest manifest;
    std::uint64_t bytes = 0;
    std::vector<Finding> findings;  // errors only
};

// Errors: the source cannot be opened (open_data_directory errors), the
// destination exists (already_exists) or its parent is missing, I/O failures.
[[nodiscard]] Result<BackupOutcome> backup_data_directory(io::FileSystem& fs,
                                                          const std::filesystem::path& source,
                                                          const std::filesystem::path& dest,
                                                          const Clock& clock);

struct BackupCheck {
    std::optional<Manifest> manifest;
    std::uint64_t files_checked = 0;
    std::uint64_t bytes_checked = 0;
    std::vector<Finding> findings;  // paths relative to the backup directory

    [[nodiscard]] bool ok() const noexcept;  // a manifest and no error findings
};

// Re-reads every file the manifest lists and checks its size and SHA-256.
// Errors: the backup directory does not exist, or an I/O failure.
[[nodiscard]] Result<BackupCheck> verify_backup(io::FileSystem& fs,
                                                const std::filesystem::path& backup);

struct RestoreOutcome {
    bool completed = false;  // false: refused because the backup failed verification
    BackupCheck check;
};

// Errors: the target exists (already_exists), its parent is missing, the
// backup is of an unsupported data format, or an I/O failure (the staging
// directory is removed when possible).
[[nodiscard]] Result<RestoreOutcome> restore_backup(io::FileSystem& fs,
                                                    const std::filesystem::path& backup,
                                                    const std::filesystem::path& target);

}  // namespace rivet::operations
