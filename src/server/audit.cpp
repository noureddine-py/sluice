#include "server/audit.hpp"

#include <cerrno>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>

#include "base/try.hpp"

namespace rivet::server {
namespace {

Result<int> open_for_append(const std::filesystem::path& path) {
    const int fd = ::open(path.c_str(), O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0600);
    if (fd < 0) {
        const int err = errno;
        return make_error(err == ENOENT ? ErrorCode::not_found : ErrorCode::io_error,
                          "cannot open the audit log {}: {}", path.string(),
                          std::generic_category().message(err));
    }
    // O_CREAT's mode applies only to a file it creates. One that existed,
    // say created by log rotation with 0644, is made private too.
    if (::fchmod(fd, 0600) != 0) {
        const int err = errno;
        (void)::close(fd);
        return make_error(ErrorCode::io_error,
                          "cannot make the audit log {} readable by its owner only: {}",
                          path.string(), std::generic_category().message(err));
    }
    return fd;
}

struct Written {
    std::size_t bytes = 0;
    int error = 0;  // 0: all of it
};

// Writes all of `data`, in as many write(2) calls as the kernel needs.
Written write_all(int fd, std::string_view data) noexcept {
    Written w;
    while (w.bytes < data.size()) {
        const ssize_t n = ::write(fd, data.data() + w.bytes, data.size() - w.bytes);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            w.error = errno;
            return w;
        }
        if (n == 0) {
            w.error = EIO;  // no progress; never loop on it
            return w;
        }
        w.bytes += static_cast<std::size_t>(n);
    }
    return w;
}

}  // namespace

Result<std::unique_ptr<AuditLog>> AuditLog::open(const std::filesystem::path& path,
                                                 const Clock& clock) {
    RIVET_ASSIGN_OR_RETURN(const int fd, open_for_append(path));
    return std::make_unique<AuditLog>(Passkey{}, path, fd, clock);
}

AuditLog::AuditLog(Passkey, std::filesystem::path path, int fd, const Clock& clock)
    : path_(std::move(path)), clock_(clock), fd_(fd) {}

AuditLog::~AuditLog() {
    (void)::close(fd_);
}

void AuditLog::record(std::string_view event, std::initializer_list<obs::Field> fields) noexcept {
    std::string line;
    try {
        line = obs::Logger::format(clock_.wall_time_ms(), obs::LogLevel::info, event, fields);
        line.push_back('\n');
        line.reserve(line.size() + 1);  // room for a leading newline after a torn write
    } catch (...) {
        // Allocation failure: nothing sensible to write.
        write_failures_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    bool written = false;
    bool first_failure = false;
    int error = 0;
    {
        const std::scoped_lock lock(mu_);
        // A failed write that got part of its line out left the file without
        // a final newline; start this line on a new one, or it would be
        // read as part of that fragment.
        if (torn_) {
            line.insert(line.begin(), '\n');
        }
        // Lines are written whole under the lock, so they never interleave.
        const Written w = write_all(fd_, line);
        written = w.error == 0;
        error = w.error;
        if (w.bytes > 0) {
            torn_ = line[w.bytes - 1] != '\n';
        }
        first_failure = !written && !failing_;
        failing_ = !written;
    }
    if (written) {
        events_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    write_failures_.fetch_add(1, std::memory_order_relaxed);
    if (first_failure) {
        // Once per run of failures, so a full disk does not flood the log.
        // Reporting allocates; see the catch for what happens without memory.
        try {
            obs::log_error("audit_write_failed",
                           {{"file", path_.string()},
                            {"audit_event", event},
                            {"error", std::generic_category().message(error)}});
        } catch (...) {
            // Without memory to format the report, a fixed one, which needs
            // none.
            constexpr std::string_view kFallback = "rivetd: an audit log write failed\n";
            // Nothing more can be done if this fails too. A void cast does
            // not silence glibc's warn_unused_result under _FORTIFY_SOURCE.
            [[maybe_unused]] const ssize_t ignored =
                ::write(STDERR_FILENO, kFallback.data(), kFallback.size());
        }
    }
}

Status AuditLog::reopen() {
    RIVET_ASSIGN_OR_RETURN(const int fd, open_for_append(path_));
    int old = -1;
    {
        const std::scoped_lock lock(mu_);
        old = fd_;
        fd_ = fd;
        failing_ = false;
    }
    (void)::close(old);
    return {};
}

AuditStats AuditLog::stats() const noexcept {
    return AuditStats{.events = events_.load(std::memory_order_relaxed),
                      .write_failures = write_failures_.load(std::memory_order_relaxed)};
}

}  // namespace rivet::server
