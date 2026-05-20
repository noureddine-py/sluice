#include "server/audit.hpp"

#include <cerrno>
#include <fcntl.h>
#include <string>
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
    return fd;
}

// Writes all of `line`; false if the kernel refused any of it.
bool write_all(int fd, std::string_view line) noexcept {
    while (!line.empty()) {
        const ssize_t n = ::write(fd, line.data(), line.size());
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        line.remove_prefix(static_cast<std::size_t>(n));
    }
    return true;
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
        // One write per line under the lock, so lines never interleave.
        written = write_all(fd_, line);
        error = written ? 0 : errno;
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
        obs::log_error("audit_write_failed", {{"file", path_.string()},
                                              {"audit_event", event},
                                              {"error", std::generic_category().message(error)}});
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
