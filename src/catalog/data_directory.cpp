#include "catalog/data_directory.hpp"

#include <string>

#include "base/try.hpp"

namespace rivet::catalog {
namespace fs = std::filesystem;

namespace {

// FORMAT is written last, so a directory without it may be a first-time
// initialisation that was interrupted. That is the case only if every entry
// is one initialisation itself creates and none holds data yet: LOCK, an
// unfinished FORMAT.tmp, and empty meta/ (or meta/ holding only an empty
// log/), topics/ and trash/. Anything else is not ours to adopt.
Result<bool> holds_only_initialisation_entries(io::FileSystem& fs, const fs::path& root) {
    RIVET_ASSIGN_OR_RETURN(const auto entries, fs.list_directory(root));
    for (const std::string& name : entries) {
        if (name == "LOCK" || name == "FORMAT.tmp") {
            continue;
        }
        if (name != "meta" && name != "topics" && name != "trash") {
            return false;
        }
        RIVET_ASSIGN_OR_RETURN(const auto inner, fs.list_directory(root / name));
        if (name == "meta" && inner.size() == 1 && inner.front() == "log") {
            RIVET_ASSIGN_OR_RETURN(const auto log, fs.list_directory(root / "meta" / "log"));
            if (!log.empty()) {
                return false;
            }
        } else if (!inner.empty()) {
            return false;
        }
    }
    return true;
}

}  // namespace

DataDirectory::DataDirectory(Passkey, io::FileSystem& fs, fs::path root,
                             std::unique_ptr<io::FileLock> lock)
    : fs_(&fs), root_(std::move(root)), lock_(std::move(lock)) {}

fs::path DataDirectory::topic_dir(std::uint64_t topic_id) const {
    return topics_dir() / std::to_string(topic_id);
}

fs::path DataDirectory::partition_dir(std::uint64_t topic_id, std::uint32_t partition) const {
    return topic_dir(topic_id) / std::to_string(partition);
}

Result<std::unique_ptr<DataDirectory>> DataDirectory::open(io::FileSystem& fs, const fs::path& root,
                                                           DataDirectoryMode mode) {
    RIVET_ASSIGN_OR_RETURN(const bool root_exists, fs.exists(root));
    if (!root_exists) {
        if (mode != DataDirectoryMode::create_if_missing) {
            return make_error(ErrorCode::not_found, "data directory {} does not exist",
                              root.string());
        }
        RIVET_TRY(fs.create_directory(root));
        if (root.has_parent_path()) {
            RIVET_TRY(fs.sync_directory(root.parent_path()));
        }
    }

    RIVET_ASSIGN_OR_RETURN(auto lock, fs.lock_exclusive(root / "LOCK"));

    const fs::path format = root / "FORMAT";
    RIVET_ASSIGN_OR_RETURN(const bool has_format, fs.exists(format));
    if (has_format) {
        RIVET_ASSIGN_OR_RETURN(const Bytes marker, io::read_file(fs, format, 256));
        if (as_string_view(marker) != kFormatMarker) {
            return make_error(ErrorCode::unsupported_format,
                              "{} has data directory format '{}', this build supports '{}'",
                              root.string(), as_string_view(marker), kFormatMarker);
        }
    } else {
        RIVET_ASSIGN_OR_RETURN(const bool ours, holds_only_initialisation_entries(fs, root));
        if (!ours) {
            return make_error(ErrorCode::invalid_argument,
                              "{} is not empty and has no FORMAT marker; refusing to use it",
                              root.string());
        }
        if (mode != DataDirectoryMode::create_if_missing) {
            return make_error(ErrorCode::not_found, "{} is not an initialised data directory",
                              root.string());
        }
    }

    auto dir = std::make_unique<DataDirectory>(Passkey{}, fs, root, std::move(lock));
    for (const fs::path& sub :
         {dir->meta_dir(), dir->metadata_log_dir(), dir->topics_dir(), dir->trash_dir()}) {
        RIVET_TRY(fs.create_directory(sub));
    }
    RIVET_TRY(fs.sync_directory(dir->meta_dir()));
    if (!has_format) {
        // Written last: a directory with FORMAT is fully initialised.
        RIVET_TRY(io::write_file_atomically(fs, format, as_bytes(kFormatMarker)));
    }
    return dir;
}

}  // namespace rivet::catalog
