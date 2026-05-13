#pragma once

// The server a benchmark runs against: an existing rivetd (--server), or one
// rivet-bench starts itself on a data directory and waits for through
// rivetd's --ready-file. Startup is timed from fork() to the ready file
// appearing, which is how the recovery workload measures recovery.

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <sys/types.h>

#include <rivet/error.hpp>

namespace rivet::bench {

struct SpawnOptions {
    std::filesystem::path rivetd;
    std::filesystem::path data_dir;
    bool create_data_dir = true;
    // section -> key -> value, over the defaults below.
    std::map<std::string, std::map<std::string, std::string>> settings{};
};

class SpawnedServer {
  public:
    // Starts rivetd and waits up to `deadline` for its ready file.
    [[nodiscard]] static Result<std::unique_ptr<SpawnedServer>> start(
        const SpawnOptions& options, std::chrono::milliseconds deadline);

    SpawnedServer() = default;
    SpawnedServer(const SpawnedServer&) = delete;
    SpawnedServer& operator=(const SpawnedServer&) = delete;
    // SIGTERM, then SIGKILL if it has not exited after 30 s.
    ~SpawnedServer();

    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] std::uint16_t metrics_port() const noexcept { return metrics_port_; }
    [[nodiscard]] pid_t pid() const noexcept { return pid_; }
    // From fork() until the ready file existed.
    [[nodiscard]] std::chrono::nanoseconds startup_time() const noexcept { return startup_; }
    // rivetd's stdout and stderr, rewritten at each start.
    [[nodiscard]] const std::filesystem::path& log_path() const noexcept { return log_; }

    // Sends `signal` and waits for the exit; the exit status, or an error.
    [[nodiscard]] Result<int> stop(int signal, std::chrono::milliseconds deadline);
    // SIGTERM, then an error with the end of rivetd's log unless it exited
    // with 0: a sanitizer report or a failed shutdown fails the run.
    [[nodiscard]] Status stop_cleanly(std::chrono::milliseconds deadline);

  private:
    pid_t pid_ = -1;
    std::uint16_t port_ = 0;
    std::uint16_t metrics_port_ = 0;
    std::chrono::nanoseconds startup_{0};
    std::filesystem::path log_;
};

// GET http://127.0.0.1:<port><path>; the body of a 200 response.
[[nodiscard]] Result<std::string> http_get(std::uint16_t port, const std::string& path);

// The sum of every series of `name` (any labels) in a Prometheus text body;
// nullopt if there is none.
[[nodiscard]] std::optional<double> metric_sum(const std::string& body, std::string_view name);

}  // namespace rivet::bench
