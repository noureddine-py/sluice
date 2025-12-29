#pragma once

// The filesystem boundary used by every component that persists state.
//
// All persistence goes through FileSystem so that tests can substitute an
// implementation that injects short I/O, failed syncs, failed renames and
// ENOSPC at precise points (tests/support/fault_injection_file_system.hpp).
// The interface is deliberately small: it exposes exactly the operations whose
// ordering the durability contract depends on.
//
// Error mapping (all implementations): ENOSPC/EDQUOT -> no_space,
// ENOENT -> not_found, EEXIST -> already_exists, EACCES/EPERM ->
// permission_denied, lock contention -> unavailable, anything else ->
// io_error. Messages name the operation and path.

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

namespace rivet::io {

enum class OpenMode : std::uint8_t {
    read_only,         // existing file, reads only
    read_write,        // existing file
    create_exclusive,  // new file; fails with already_exists if present
    create_or_open,    // existing or new file
};

// A positioned-I/O file handle. Implementations retry EINTR and short
// transfers internally. Reads may run concurrently with each other and with
// writes to disjoint ranges; mutating calls on one File must be serialised by
// the owner.
class File {
  public:
    File() = default;
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    virtual ~File() = default;

    // Reads up to dst.size() bytes at `offset` and returns the count read. A
    // count below dst.size() means end of file was reached.
    [[nodiscard]] virtual Result<std::size_t> read_at(std::uint64_t offset,
                                                      MutableByteSpan dst) const = 0;

    // Writes every byte of `src` at `offset` or fails. After a failure an
    // unknown prefix of `src` may be in the file; callers that need a clean
    // state must truncate.
    [[nodiscard]] virtual Status write_at(std::uint64_t offset, ByteSpan src) = 0;

    // fdatasync(2): file data plus the metadata needed to read it back.
    // A failure is permanent for this file; callers must not retry and treat
    // a later success as covering earlier writes.
    [[nodiscard]] virtual Status sync_data() = 0;

    // fsync(2): data and all metadata.
    [[nodiscard]] virtual Status sync() = 0;

    [[nodiscard]] virtual Status truncate(std::uint64_t size) = 0;
    [[nodiscard]] virtual Result<std::uint64_t> size() const = 0;
    [[nodiscard]] virtual const std::filesystem::path& path() const noexcept = 0;
};

// An exclusive advisory lock, released when the object is destroyed.
class FileLock {
  public:
    FileLock() = default;
    FileLock(const FileLock&) = delete;
    FileLock& operator=(const FileLock&) = delete;
    virtual ~FileLock() = default;
};

class FileSystem {
  public:
    FileSystem() = default;
    FileSystem(const FileSystem&) = delete;
    FileSystem& operator=(const FileSystem&) = delete;
    virtual ~FileSystem() = default;

    [[nodiscard]] virtual Result<std::unique_ptr<File>> open(const std::filesystem::path& path,
                                                             OpenMode mode) = 0;

    // Creates one directory level. Succeeds if it already exists as a
    // directory. The new entry is durable only after sync_directory(parent).
    [[nodiscard]] virtual Status create_directory(const std::filesystem::path& path) = 0;

    // fsync(2) on a directory, making creations, renames and removals of its
    // entries durable.
    [[nodiscard]] virtual Status sync_directory(const std::filesystem::path& path) = 0;

    // rename(2): atomically replaces `to` if it exists. Both paths must be on
    // the same filesystem.
    [[nodiscard]] virtual Status rename(const std::filesystem::path& from,
                                        const std::filesystem::path& to) = 0;

    // Removes one file; not_found if it does not exist.
    [[nodiscard]] virtual Status remove_file(const std::filesystem::path& path) = 0;

    // Removes a directory tree; succeeds if the path does not exist.
    [[nodiscard]] virtual Status remove_tree(const std::filesystem::path& path) = 0;

    // Entry names (not paths) in lexicographic order, excluding "." and "..".
    [[nodiscard]] virtual Result<std::vector<std::string>> list_directory(
        const std::filesystem::path& path) = 0;

    [[nodiscard]] virtual Result<bool> exists(const std::filesystem::path& path) = 0;

    // Takes an exclusive lock on `path`, creating the file if needed. Fails
    // with `unavailable` if another holder (in this or another process) owns
    // it. The holder's pid is written into the file for diagnostics.
    [[nodiscard]] virtual Result<std::unique_ptr<FileLock>> lock_exclusive(
        const std::filesystem::path& path) = 0;

    // Takes a shared lock on an existing file without creating or writing
    // it. Any number of shared holders may coexist; they exclude an exclusive
    // holder and are excluded by one (unavailable, naming the holder's pid).
    // not_found if the file does not exist. Read-only tools use this so they
    // never modify the directory they inspect.
    [[nodiscard]] virtual Result<std::unique_ptr<FileLock>> lock_shared(
        const std::filesystem::path& path) = 0;

    // Bytes available to unprivileged users on the filesystem holding `path`.
    [[nodiscard]] virtual Result<std::uint64_t> available_bytes(
        const std::filesystem::path& path) = 0;
};

// The real POSIX implementation. The returned object is process-wide and
// thread-safe.
[[nodiscard]] FileSystem& posix_file_system();

// Reads exactly dst.size() bytes or fails with `error_code` on a short read.
[[nodiscard]] Status read_exact(const File& file, std::uint64_t offset, MutableByteSpan dst,
                                ErrorCode error_code = ErrorCode::corrupt_data);

// Writes `contents` to `path` crash-atomically: write a temporary sibling,
// sync it, rename it over `path`, then sync the parent directory. After a
// crash `path` holds either the old or the new contents, never a mix.
[[nodiscard]] Status write_file_atomically(FileSystem& fs, const std::filesystem::path& path,
                                           ByteSpan contents);

// Reads a whole file of at most `max_size` bytes.
[[nodiscard]] Result<Bytes> read_file(FileSystem& fs, const std::filesystem::path& path,
                                      std::uint64_t max_size);

}  // namespace rivet::io
