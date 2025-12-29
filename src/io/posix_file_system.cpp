#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <string>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <system_error>
#include <unistd.h>

#include "base/checked.hpp"
#include "base/try.hpp"
#include "io/file_system.hpp"

namespace rivet::io {
namespace {

namespace fs = std::filesystem;

ErrorCode code_for_errno(int err) noexcept {
    switch (err) {
        case ENOSPC:
        case EDQUOT:
            return ErrorCode::no_space;
        case ENOENT:
            return ErrorCode::not_found;
        case EEXIST:
            return ErrorCode::already_exists;
        case EACCES:
        case EPERM:
            return ErrorCode::permission_denied;
        case EWOULDBLOCK:
            return ErrorCode::unavailable;
        default:
            return ErrorCode::io_error;
    }
}

Error errno_error(int err, std::string_view op, const fs::path& path) {
    return make_error(code_for_errno(err), "{} {}: {}", op, path.string(),
                      std::error_code(err, std::generic_category()).message());
}

// Owns one file descriptor. Close errors are ignored on purpose: by the time a
// descriptor is closed every write that matters has already been synced and
// checked, and retrying close(2) after EINTR is unsafe on Linux.
class UniqueFd {
  public:
    explicit UniqueFd(int fd) noexcept : fd_(fd) {}
    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;
    UniqueFd(UniqueFd&& other) noexcept : fd_(other.fd_) { other.fd_ = -1; }
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset();
            fd_ = other.fd_;
            other.fd_ = -1;
        }
        return *this;
    }
    ~UniqueFd() { reset(); }

    [[nodiscard]] int get() const noexcept { return fd_; }

  private:
    void reset() noexcept {
        if (fd_ >= 0) {
            (void)::close(fd_);
            fd_ = -1;
        }
    }

    int fd_;
};

Result<UniqueFd> open_fd(const fs::path& path, int flags, mode_t mode = 0644) {
    for (;;) {
        const int fd = ::open(path.c_str(), flags | O_CLOEXEC, mode);
        if (fd >= 0) {
            return UniqueFd(fd);
        }
        if (errno != EINTR) {
            return errno_error(errno, "open", path);
        }
    }
}

class PosixFile final : public File {
  public:
    PosixFile(UniqueFd fd, fs::path path) : fd_(std::move(fd)), path_(std::move(path)) {}

    Result<std::size_t> read_at(std::uint64_t offset, MutableByteSpan dst) const override {
        std::size_t done = 0;
        while (done < dst.size()) {
            const auto pos = checked_add<std::uint64_t>(offset, done);
            const auto off = pos ? checked_cast<off_t>(*pos) : std::nullopt;
            if (!off) {
                return make_error(ErrorCode::io_error, "read offset overflow on {}",
                                  path_.string());
            }
            const ssize_t n = ::pread(fd_.get(), dst.data() + done, dst.size() - done, *off);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return errno_error(errno, "pread", path_);
            }
            if (n == 0) {
                break;  // end of file
            }
            done += static_cast<std::size_t>(n);
        }
        return done;
    }

    Status write_at(std::uint64_t offset, ByteSpan src) override {
        std::size_t done = 0;
        while (done < src.size()) {
            const auto pos = checked_add<std::uint64_t>(offset, done);
            const auto off = pos ? checked_cast<off_t>(*pos) : std::nullopt;
            if (!off) {
                return make_error(ErrorCode::io_error, "write offset overflow on {}",
                                  path_.string());
            }
            const ssize_t n = ::pwrite(fd_.get(), src.data() + done, src.size() - done, *off);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return errno_error(errno, "pwrite", path_);
            }
            done += static_cast<std::size_t>(n);
        }
        return {};
    }

    Status sync_data() override { return sync_with(::fdatasync, "fdatasync"); }
    Status sync() override { return sync_with(::fsync, "fsync"); }

    Status truncate(std::uint64_t size) override {
        const auto len = checked_cast<off_t>(size);
        if (!len) {
            return make_error(ErrorCode::invalid_argument, "truncate size {} too large", size);
        }
        for (;;) {
            if (::ftruncate(fd_.get(), *len) == 0) {
                return {};
            }
            if (errno != EINTR) {
                return errno_error(errno, "ftruncate", path_);
            }
        }
    }

    Result<std::uint64_t> size() const override {
        struct stat st {};
        if (::fstat(fd_.get(), &st) != 0) {
            return errno_error(errno, "fstat", path_);
        }
        return static_cast<std::uint64_t>(st.st_size);
    }

    const fs::path& path() const noexcept override { return path_; }

  private:
    Status sync_with(int (*fn)(int), std::string_view op) {
        // EINTR means the call was interrupted before reporting an outcome, so
        // retrying cannot mask a write-back error. Any other error is final.
        for (;;) {
            if (fn(fd_.get()) == 0) {
                return {};
            }
            if (errno != EINTR) {
                return errno_error(errno, op, path_);
            }
        }
    }

    UniqueFd fd_;
    fs::path path_;
};

class PosixFileLock final : public FileLock {
  public:
    explicit PosixFileLock(UniqueFd fd) : fd_(std::move(fd)) {}
    // Closing the descriptor releases the flock.

  private:
    UniqueFd fd_;
};

class PosixFileSystem final : public FileSystem {
  public:
    Result<std::unique_ptr<File>> open(const fs::path& path, OpenMode mode) override {
        int flags = 0;
        switch (mode) {
            case OpenMode::read_only:
                flags = O_RDONLY;
                break;
            case OpenMode::read_write:
                flags = O_RDWR;
                break;
            case OpenMode::create_exclusive:
                flags = O_RDWR | O_CREAT | O_EXCL;
                break;
            case OpenMode::create_or_open:
                flags = O_RDWR | O_CREAT;
                break;
        }
        RIVET_ASSIGN_OR_RETURN(UniqueFd fd, open_fd(path, flags));
        return std::unique_ptr<File>(std::make_unique<PosixFile>(std::move(fd), path));
    }

    Status create_directory(const fs::path& path) override {
        if (::mkdir(path.c_str(), 0755) == 0) {
            return {};
        }
        const int err = errno;
        if (err == EEXIST) {
            struct stat st {};
            if (::stat(path.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
                return {};
            }
        }
        return errno_error(err, "mkdir", path);
    }

    Status sync_directory(const fs::path& path) override {
        RIVET_ASSIGN_OR_RETURN(UniqueFd fd, open_fd(path, O_RDONLY | O_DIRECTORY));
        for (;;) {
            if (::fsync(fd.get()) == 0) {
                return {};
            }
            if (errno != EINTR) {
                return errno_error(errno, "fsync directory", path);
            }
        }
    }

    Status rename(const fs::path& from, const fs::path& to) override {
        if (::rename(from.c_str(), to.c_str()) != 0) {
            return errno_error(errno, "rename to " + to.string() + " from", from);
        }
        return {};
    }

    Status remove_file(const fs::path& path) override {
        if (::unlink(path.c_str()) != 0) {
            return errno_error(errno, "unlink", path);
        }
        return {};
    }

    Status remove_tree(const fs::path& path) override {
        std::error_code ec;
        fs::remove_all(path, ec);
        if (ec) {
            return errno_error(ec.value(), "remove tree", path);
        }
        return {};
    }

    Result<std::vector<std::string>> list_directory(const fs::path& path) override {
        std::error_code ec;
        fs::directory_iterator it(path, ec);
        if (ec) {
            return errno_error(ec.value(), "list directory", path);
        }
        std::vector<std::string> names;
        for (const fs::directory_iterator end; it != end; it.increment(ec)) {
            if (ec) {
                return errno_error(ec.value(), "list directory", path);
            }
            names.push_back(it->path().filename().string());
        }
        if (ec) {
            return errno_error(ec.value(), "list directory", path);
        }
        std::sort(names.begin(), names.end());
        return names;
    }

    Result<bool> exists(const fs::path& path) override {
        struct stat st {};
        if (::stat(path.c_str(), &st) == 0) {
            return true;
        }
        if (errno == ENOENT || errno == ENOTDIR) {
            return false;
        }
        return errno_error(errno, "stat", path);
    }

    Result<std::unique_ptr<FileLock>> lock_exclusive(const fs::path& path) override {
        RIVET_ASSIGN_OR_RETURN(UniqueFd fd, open_fd(path, O_RDWR | O_CREAT));
        for (;;) {
            if (::flock(fd.get(), LOCK_EX | LOCK_NB) == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EWOULDBLOCK) {
                std::string holder = read_lock_holder(fd.get());
                return make_error(ErrorCode::unavailable, "{} is locked by another process{}",
                                  path.string(), holder.empty() ? "" : " (pid " + holder + ")");
            }
            return errno_error(errno, "flock", path);
        }
        // Record the holder for diagnostics only; correctness rests on flock.
        const std::string pid = std::to_string(::getpid()) + "\n";
        if (::ftruncate(fd.get(), 0) == 0) {
            // A failed write only loses the diagnostic; the lock is held either way.
            [[maybe_unused]] const ssize_t written = ::pwrite(fd.get(), pid.data(), pid.size(), 0);
        }
        return std::unique_ptr<FileLock>(std::make_unique<PosixFileLock>(std::move(fd)));
    }

    Result<std::unique_ptr<FileLock>> lock_shared(const fs::path& path) override {
        RIVET_ASSIGN_OR_RETURN(UniqueFd fd, open_fd(path, O_RDONLY));
        for (;;) {
            if (::flock(fd.get(), LOCK_SH | LOCK_NB) == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EWOULDBLOCK) {
                const std::string holder = read_lock_holder(fd.get());
                return make_error(ErrorCode::unavailable, "{} is locked by another process{}",
                                  path.string(), holder.empty() ? "" : " (pid " + holder + ")");
            }
            return errno_error(errno, "flock", path);
        }
        return std::unique_ptr<FileLock>(std::make_unique<PosixFileLock>(std::move(fd)));
    }

    Result<std::uint64_t> available_bytes(const fs::path& path) override {
        struct statvfs st {};
        if (::statvfs(path.c_str(), &st) != 0) {
            return errno_error(errno, "statvfs", path);
        }
        const auto bytes = checked_mul<std::uint64_t>(st.f_bavail, st.f_frsize);
        return bytes.value_or(std::numeric_limits<std::uint64_t>::max());
    }

  private:
    static std::string read_lock_holder(int fd) {
        char buf[32] = {};
        const ssize_t n = ::pread(fd, buf, sizeof(buf) - 1, 0);
        if (n <= 0) {
            return {};
        }
        std::string s(buf, static_cast<std::size_t>(n));
        while (!s.empty() && (s.back() == '\n' || s.back() == ' ')) {
            s.pop_back();
        }
        return s;
    }
};

}  // namespace

FileSystem& posix_file_system() {
    static PosixFileSystem instance;
    return instance;
}

Status read_exact(const File& file, std::uint64_t offset, MutableByteSpan dst,
                  ErrorCode error_code) {
    RIVET_ASSIGN_OR_RETURN(const std::size_t n, file.read_at(offset, dst));
    if (n != dst.size()) {
        return make_error(error_code, "short read of {}: wanted {} bytes at offset {}, got {}",
                          file.path().string(), dst.size(), offset, n);
    }
    return {};
}

Status write_file_atomically(FileSystem& fs, const fs::path& path, ByteSpan contents) {
    fs::path tmp = path;
    tmp += ".tmp";
    {
        RIVET_ASSIGN_OR_RETURN(auto file, fs.open(tmp, OpenMode::create_or_open));
        RIVET_TRY(file->truncate(0));
        RIVET_TRY(file->write_at(0, contents));
        RIVET_TRY(file->sync());
    }
    RIVET_TRY(fs.rename(tmp, path));
    const fs::path parent = path.has_parent_path() ? path.parent_path() : fs::path(".");
    return fs.sync_directory(parent);
}

Result<Bytes> read_file(FileSystem& fs, const fs::path& path, std::uint64_t max_size) {
    RIVET_ASSIGN_OR_RETURN(auto file, fs.open(path, OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
    if (size > max_size) {
        return make_error(ErrorCode::resource_exhausted, "{} is {} bytes, limit is {}",
                          path.string(), size, max_size);
    }
    Bytes out(static_cast<std::size_t>(size));
    RIVET_TRY(read_exact(*file, 0, out, ErrorCode::io_error));
    return out;
}

}  // namespace rivet::io
