#pragma once

// The audit log (security.audit_log; docs/security/threat-model.md section
// 6): one logfmt line per security-relevant event, in its own file, so that
// "who changed or was refused what, from where" survives log-level changes
// and the volume of the operational log.
//
// Recorded:
//   authenticated          a session's principal, peer and mechanism
//   authentication_failed  peer, mechanism and reason; the credential is
//                          never written, not even redacted
//   permission_denied      principal, peer, request, resource, operation
//   admin                  every administrative request (create, alter, delete
//                          and add partitions to topics; a manual reset of
//                          group positions) with its outcome
//   security_reloaded, quota_policy_reloaded, and the failures of both
// Not recorded: publishes, fetches and group heartbeats, which are the
// traffic itself and would drown the events above.
//
// A line is written with write(2) before the response to the request it
// describes is sent, but not synced: an operating-system crash can lose the
// last lines, as it can lose the operational log. A write cut short (a full
// disk) leaves a fragment; the next line starts after a newline, so a
// fragment never merges with a whole line. The file is opened with O_APPEND
// and made mode 0600 whether or not it existed, and reopened at its path on
// SIGHUP so that log rotation works by renaming the file and signalling
// rivetd. Writes are synchronous: the path should be a regular file on a
// local filesystem, since a stalled destination (a FIFO without a reader, a
// hung network mount) stalls the requests that record events.
//
// Thread-safe.

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <string_view>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "observability/log.hpp"

namespace rivet::server {

// Where audit events go. The server records through this; tests capture it.
class AuditSink {
  public:
    virtual ~AuditSink() = default;
    // Records one event. Never throws; a failed write is counted, not
    // reported to the request.
    virtual void record(std::string_view event,
                        std::initializer_list<obs::Field> fields) noexcept = 0;
};

struct AuditStats {
    std::uint64_t events = 0;
    std::uint64_t write_failures = 0;
};

class AuditLog final : public AuditSink {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Opens (creating, mode 0600) `path` for appending.
    [[nodiscard]] static Result<std::unique_ptr<AuditLog>> open(const std::filesystem::path& path,
                                                                const Clock& clock);

    AuditLog(Passkey, std::filesystem::path path, int fd, const Clock& clock);
    AuditLog(const AuditLog&) = delete;
    AuditLog& operator=(const AuditLog&) = delete;
    ~AuditLog() override;

    void record(std::string_view event, std::initializer_list<obs::Field> fields) noexcept override;

    // Opens the path again and switches to the new file, for rotation. On
    // failure keeps writing to the current one.
    [[nodiscard]] Status reopen();

    [[nodiscard]] AuditStats stats() const noexcept;
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

  private:
    const std::filesystem::path path_;
    const Clock& clock_;
    std::mutex mu_;  // guards fd_ and the write of a line
    int fd_;
    std::atomic<std::uint64_t> events_{0};
    std::atomic<std::uint64_t> write_failures_{0};
    bool failing_ = false;  // guarded by mu_: the last write failed
    // Guarded by mu_: the file ends inside a line, after a write cut short.
    // Kept across reopen(), which may reopen the same file.
    bool torn_ = false;
};

}  // namespace rivet::server
