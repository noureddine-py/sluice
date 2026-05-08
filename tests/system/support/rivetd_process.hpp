#pragma once

// The real rivetd and rivet-admin binaries as child processes, for
// process-level acceptance tests (docs/engineering/acceptance.md).
//
// A RivetdProcess writes a configuration file, starts rivetd with it and
// --ready-file, and learns the ports it chose (port 0) from the ready file,
// which rivetd writes atomically once both listeners are bound. Readiness is
// GET /readyz answering 200.
// Every wait has a deadline; child exits are waited for with a pidfd, never
// a fixed sleep. A child is killed (SIGKILL) when its handle is destroyed,
// and also if the test process itself dies (PR_SET_PDEATHSIG), so a failed
// assertion never leaves a server running. stderr is kept in a file and
// included in failure messages through describe().

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <ostream>
#include <string>
#include <vector>

namespace rivet::test {

inline constexpr std::chrono::milliseconds kProcessDeadline{20'000};

struct ExitStatus {
    bool exited = false;  // false: killed by `signal`
    int code = -1;
    int signal = 0;

    friend bool operator==(const ExitStatus&, const ExitStatus&) = default;
};

[[nodiscard]] std::string to_string(const ExitStatus& status);
// For gtest's failure messages.
void PrintTo(const ExitStatus& status, std::ostream* os);

struct HttpResponse {
    int status = 0;  // 0 if no response arrived in time
    std::string body;
};

// GET http://127.0.0.1:<port><path> with HTTP/1.0; status 0 on failure.
[[nodiscard]] HttpResponse http_get(std::uint16_t port, const std::string& path,
                                    std::chrono::milliseconds timeout = std::chrono::seconds(5));

struct RivetdOptions {
    std::filesystem::path data_dir{};  // the fixture's data_ when empty
    bool create_data_dir = true;
    // Extra configuration lines, appended to their [section] (e.g.
    // {"storage", "os_buffered_sync_interval = 20ms"}).
    std::vector<std::pair<std::string, std::string>> extra{};
    // Environment variables for rivetd, set over the test's own (e.g.
    // {"LD_PRELOAD", "..."}).
    std::vector<std::pair<std::string, std::string>> environment{};
};

class RivetdProcess {
  public:
    // Writes `<workdir>/rivetd-<n>.conf` and starts rivetd. Use start_ready()
    // unless the process is expected to fail.
    explicit RivetdProcess(const std::filesystem::path& workdir, const RivetdOptions& options);
    RivetdProcess(const RivetdProcess&) = delete;
    RivetdProcess& operator=(const RivetdProcess&) = delete;
    ~RivetdProcess();

    // Waits for the ready file and for /readyz to answer 200.
    [[nodiscard]] bool wait_ready(std::chrono::milliseconds deadline = kProcessDeadline);
    // Waits for the ready file only (a server that starts not ready).
    [[nodiscard]] bool wait_listening(std::chrono::milliseconds deadline = kProcessDeadline);

    [[nodiscard]] int pid() const noexcept { return pid_; }
    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] std::uint16_t metrics_port() const noexcept { return metrics_port_; }
    [[nodiscard]] const std::filesystem::path& config_path() const noexcept { return config_; }

    // Sends `signal` and waits for the exit; nullopt if it does not exit in
    // time (the process is then killed).
    std::optional<ExitStatus> stop(int signal,
                                   std::chrono::milliseconds deadline = kProcessDeadline);
    // For a process expected to exit on its own.
    std::optional<ExitStatus> wait_exit(std::chrono::milliseconds deadline = kProcessDeadline);
    [[nodiscard]] bool running() const noexcept { return pid_ > 0 && !exit_; }

    [[nodiscard]] std::string stderr_text() const;
    // "rivetd pid N (state): <stderr>", for failure messages.
    [[nodiscard]] std::string describe() const;

  private:
    std::optional<ExitStatus> reap(std::chrono::milliseconds deadline);

    std::filesystem::path config_;
    std::filesystem::path ready_;
    std::filesystem::path stderr_;
    int pid_ = -1;
    int pidfd_ = -1;
    std::optional<ExitStatus> exit_;
    std::uint16_t port_ = 0;
    std::uint16_t metrics_port_ = 0;
};

struct CommandOutput {
    ExitStatus status;
    std::string out;
    std::string err;
};

// Runs a binary to completion (no shell) with a deadline, capturing its output.
[[nodiscard]] CommandOutput run_command(const std::string& binary,
                                        const std::vector<std::string>& args,
                                        std::chrono::milliseconds deadline = kProcessDeadline);

}  // namespace rivet::test
