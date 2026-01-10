#pragma once

// Read-only access to a data directory's catalog (docs/contracts/metadata.md).
//
// catalog::Catalog::open journals a new incarnation and finishes pending
// deletions, so tools cannot use it. read_catalog() reproduces its replay -
// snapshot, then every metadata-log entry from the snapshot's offset - from
// the public codec and the read-only log reader, and reports anything that
// would stop rivetd from starting instead of failing.

#include <filesystem>
#include <memory>
#include <optional>
#include <vector>

#include <rivet/error.hpp>

#include "catalog/metadata_codec.hpp"
#include "io/file_system.hpp"
#include "operations/log_reader.hpp"

namespace rivet::operations {

// Opens `root` for a read-only tool: not_found if it does not exist or has
// no FORMAT marker, unsupported_format if FORMAT names another layout
// version, and, with `take_lock`, unavailable (naming the holder's pid) if
// rivetd holds LOCK. The lock is shared - it excludes rivetd, not other
// tools - and never creates or writes LOCK; it is held while the returned
// object lives. The result is null without `take_lock`, or when LOCK does
// not exist because no rivetd has opened the directory. FORMAT is checked
// before LOCK is touched.
[[nodiscard]] Result<std::unique_ptr<io::FileLock>> open_data_directory(
    io::FileSystem& fs, const std::filesystem::path& root, bool take_lock);

struct CatalogView {
    catalog::CatalogState state;
    bool snapshot_present = false;
    std::uint64_t snapshot_applied_offset = 0;
    PartitionScan metadata_log;
    std::uint64_t entries_replayed = 0;
    bool usable = true;  // false if rivetd would refuse to start
};

// Replays the catalog of the data directory at `root` (opened with
// open_data_directory) without writing. Problems that would stop startup
// are findings with severity error and clear `usable`; the state then holds
// what was replayed before the problem.
[[nodiscard]] Result<CatalogView> read_catalog(io::FileSystem& fs,
                                               const std::filesystem::path& root,
                                               std::vector<Finding>& findings);

}  // namespace rivet::operations
