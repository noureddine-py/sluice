#pragma once

// Ownership and layout of a data directory (docs/contracts/metadata.md,
// "Data directory"). Holding a DataDirectory means holding its LOCK; the lock
// is released when the object is destroyed.

#include <cstdint>
#include <filesystem>
#include <memory>

#include <rivet/error.hpp>

#include "io/file_system.hpp"

namespace rivet::catalog {

inline constexpr std::string_view kFormatMarker = "rivet-data-directory 1\n";

enum class DataDirectoryMode : std::uint8_t {
    open_existing,      // fail with not_found unless FORMAT is present
    create_if_missing,  // initialise an absent or empty directory
};

class DataDirectory {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Takes the lock, then checks or writes FORMAT and the fixed
    // subdirectories. A directory without FORMAT is initialised (with
    // create_if_missing) only if it is empty or holds nothing but the entries
    // an interrupted initialisation leaves behind; anything else is refused in
    // either mode so that Rivet never adopts an unrelated directory.
    [[nodiscard]] static Result<std::unique_ptr<DataDirectory>> open(
        io::FileSystem& fs, const std::filesystem::path& root, DataDirectoryMode mode);

    DataDirectory(Passkey, io::FileSystem& fs, std::filesystem::path root,
                  std::unique_ptr<io::FileLock> lock);
    DataDirectory(const DataDirectory&) = delete;
    DataDirectory& operator=(const DataDirectory&) = delete;
    ~DataDirectory() = default;

    [[nodiscard]] io::FileSystem& file_system() const noexcept { return *fs_; }
    [[nodiscard]] const std::filesystem::path& root() const noexcept { return root_; }
    [[nodiscard]] std::filesystem::path meta_dir() const { return root_ / "meta"; }
    [[nodiscard]] std::filesystem::path metadata_log_dir() const { return meta_dir() / "log"; }
    [[nodiscard]] std::filesystem::path snapshot_path() const { return meta_dir() / "snapshot"; }
    [[nodiscard]] std::filesystem::path topics_dir() const { return root_ / "topics"; }
    [[nodiscard]] std::filesystem::path trash_dir() const { return root_ / "trash"; }
    // Topic and partition paths are built from numeric ids only.
    [[nodiscard]] std::filesystem::path topic_dir(std::uint64_t topic_id) const;
    [[nodiscard]] std::filesystem::path partition_dir(std::uint64_t topic_id,
                                                      std::uint32_t partition) const;

  private:
    io::FileSystem* fs_;
    std::filesystem::path root_;
    std::unique_ptr<io::FileLock> lock_;
};

}  // namespace rivet::catalog
