#include "system/support/rivetd_process.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <fcntl.h>
#include <format>
#include <fstream>
#include <map>
#include <netinet/in.h>
#include <poll.h>
#include <regex>
#include <sstream>
#include <string_view>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include <gtest/gtest.h>

#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

std::atomic<int> g_instance{0};

// Through rdbuf(): GCC 13 at -O2 reports a false null dereference when a
// string is built from istreambuf_iterators here.
std::string slurp(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::ostringstream out;
    out << in.rdbuf();
    return out.str();
}

int remaining_ms(Clock::time_point deadline) {
    const auto left =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
    return left > 0 ? static_cast<int>(left) : 0;
}

ExitStatus decode(int status) {
    if (WIFEXITED(status)) {
        return {.exited = true, .code = WEXITSTATUS(status), .signal = 0};
    }
    return {.exited = false, .code = -1, .signal = WIFSIGNALED(status) ? WTERMSIG(status) : 0};
}

// The test's environment with `extra` set over it, as "NAME=value" strings.
std::vector<std::string> environment_with(
    const std::vector<std::pair<std::string, std::string>>& extra) {
    std::vector<std::string> out;
    for (char** e = environ; *e != nullptr; ++e) {
        const std::string_view entry(*e);
        const std::string_view name = entry.substr(0, entry.find('='));
        if (std::none_of(extra.begin(), extra.end(),
                         [&](const auto& kv) { return kv.first == name; })) {
            out.emplace_back(entry);
        }
    }
    for (const auto& [name, value] : extra) {
        std::string entry = name;
        entry += '=';
        entry += value;
        out.push_back(std::move(entry));
    }
    return out;
}

std::vector<char*> pointers(std::vector<std::string>& strings) {
    std::vector<char*> out;
    out.reserve(strings.size() + 1);
    for (std::string& s : strings) {
        out.push_back(s.data());
    }
    out.push_back(nullptr);
    return out;
}

// fork + exec with stdout and stderr redirected to files and `environment`
// set over the test's own. The child is killed if the test process dies
// first. Everything the child needs is prepared before fork().
int spawn(const std::string& binary, const std::vector<std::string>& args, const fs::path& out,
          const fs::path& err,
          const std::vector<std::pair<std::string, std::string>>& environment = {}) {
    std::vector<std::string> storage{binary};
    storage.insert(storage.end(), args.begin(), args.end());
    const std::vector<char*> argv = pointers(storage);
    std::vector<std::string> env_storage = environment_with(environment);
    const std::vector<char*> envp = pointers(env_storage);
    const pid_t parent = ::getpid();
    const pid_t pid = ::fork();
    if (pid == 0) {
        (void)::prctl(PR_SET_PDEATHSIG, SIGKILL);
        if (::getppid() != parent) {
            ::_exit(127);  // the parent died before prctl took effect
        }
        const int in_fd = ::open("/dev/null", O_RDONLY);
        const int out_fd = ::open(out.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        const int err_fd = ::open(err.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        if (in_fd < 0 || out_fd < 0 || err_fd < 0 || ::dup2(in_fd, 0) < 0 || ::dup2(out_fd, 1) < 0
            || ::dup2(err_fd, 2) < 0) {
            ::_exit(127);
        }
        ::execve(argv[0], argv.data(), envp.data());
        ::_exit(127);
    }
    return pid;
}

// Waits for `pid` to exit by `deadline`; reaps it.
std::optional<ExitStatus> wait_for(int pid, int pidfd, Clock::time_point deadline) {
    if (pidfd >= 0) {
        pollfd p{.fd = pidfd, .events = POLLIN, .revents = 0};
        for (;;) {
            const int ready = ::poll(&p, 1, remaining_ms(deadline));
            if (ready > 0) {
                break;
            }
            if (ready == 0 || errno != EINTR) {
                return std::nullopt;
            }
        }
        int status = 0;
        return ::waitpid(pid, &status, 0) == pid ? std::optional(decode(status)) : std::nullopt;
    }
    // No pidfd (very old kernel): poll waitpid.
    for (;;) {
        int status = 0;
        if (::waitpid(pid, &status, WNOHANG) == pid) {
            return decode(status);
        }
        if (Clock::now() >= deadline) {
            return std::nullopt;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

// A file descriptor that becomes readable when `pid` exits; -1 if the kernel
// has no pidfd_open (then waits fall back to polling waitpid).
int open_pidfd(int pid) {
    return static_cast<int>(::syscall(SYS_pidfd_open, pid, 0));
}

// The value of `key=` in rivetd's ready file, if present and a port number.
std::optional<std::uint16_t> ready_value(const std::string& text, std::string_view key) {
    std::istringstream lines(text);
    for (std::string line; std::getline(lines, line);) {
        if (line.size() > key.size() && line.starts_with(key) && line[key.size()] == '=') {
            std::uint16_t value = 0;
            const char* begin = line.data() + key.size() + 1;
            const char* end = line.data() + line.size();
            if (std::from_chars(begin, end, value).ptr == end && value != 0) {
                return value;
            }
        }
    }
    return std::nullopt;
}

}  // namespace

std::string to_string(const ExitStatus& status) {
    return status.exited ? std::format("exited with code {}", status.code)
                         : std::format("killed by signal {}", status.signal);
}

void PrintTo(const ExitStatus& status, std::ostream* os) {
    *os << to_string(status);
}

HttpResponse http_get(std::uint16_t port, const std::string& path,
                      std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    HttpResponse out;
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (fd < 0) {
        return out;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): the sockets API
    const int rc = ::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr));
    pollfd p{.fd = fd, .events = POLLOUT, .revents = 0};
    const auto close_and = [&](HttpResponse r) {
        ::close(fd);
        return r;
    };
    if (rc != 0 && (errno != EINPROGRESS || ::poll(&p, 1, remaining_ms(deadline)) != 1)) {
        return close_and(out);
    }
    int so_error = 0;
    socklen_t len = sizeof(so_error);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &len) != 0 || so_error != 0) {
        return close_and(out);
    }
    const std::string request = "GET " + path + " HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n";
    if (::send(fd, request.data(), request.size(), MSG_NOSIGNAL)
        != static_cast<ssize_t>(request.size())) {
        return close_and(out);
    }
    std::string response;
    char buf[4096];
    for (;;) {
        p = {.fd = fd, .events = POLLIN, .revents = 0};
        if (::poll(&p, 1, remaining_ms(deadline)) != 1) {
            return close_and(out);
        }
        const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n < 0 && (errno == EAGAIN || errno == EINTR)) {
            continue;
        }
        if (n <= 0) {
            break;
        }
        response.append(buf, static_cast<std::size_t>(n));
    }
    std::smatch m;
    static const std::regex status_line(R"(^HTTP/1\.[01] (\d{3}))");
    if (std::regex_search(response, m, status_line)) {
        out.status = std::stoi(m[1].str());
        const auto body = response.find("\r\n\r\n");
        out.body = body == std::string::npos ? std::string() : response.substr(body + 4);
    }
    return close_and(out);
}

RivetdProcess::RivetdProcess(const fs::path& workdir, const RivetdOptions& options) {
    const int n = g_instance.fetch_add(1);
    config_ = workdir / std::format("rivetd-{}.conf", n);
    ready_ = workdir / std::format("rivetd-{}.ready", n);
    stderr_ = workdir / std::format("rivetd-{}.stderr", n);

    std::map<std::string, std::map<std::string, std::string>> settings{
        {"server",
         {{"listen_address", "\"127.0.0.1\""},
          {"port", "0"},
          {"drain_timeout", "2s"},
          {"handshake_timeout", "5s"}}},
        {"storage",
         {{"data_dir", "\"" + options.data_dir.string() + "\""},
          {"create_data_dir", options.create_data_dir ? "true" : "false"},
          {"storage_threads", "2"},
          {"maintenance_interval", "200ms"}}},
        {"metrics", {{"enabled", "true"}, {"listen_address", "\"127.0.0.1\""}, {"port", "0"}}},
        {"log", {{"level", "info"}}},
    };
    for (const auto& [section, line] : options.extra) {
        const auto eq = line.find('=');
        const auto trim = [](std::string s) {
            s.erase(0, s.find_first_not_of(' '));
            s.erase(s.find_last_not_of(' ') + 1);
            return s;
        };
        settings[section][trim(line.substr(0, eq))] = trim(line.substr(eq + 1));
    }
    std::string text;
    for (const auto& [section, keys] : settings) {
        text += std::format("[{}]\n", section);
        for (const auto& [key, value] : keys) {
            text += std::format("{} = {}\n", key, value);
        }
    }
    std::ofstream(config_) << text;

    pid_ = spawn(RIVETD_PATH, {"--config", config_.string(), "--ready-file", ready_.string()},
                 workdir / std::format("rivetd-{}.stdout", n), stderr_, options.environment);
    if (pid_ < 0) {
        ADD_FAILURE() << "fork failed";
        return;
    }
    pidfd_ = open_pidfd(pid_);
}

RivetdProcess::~RivetdProcess() {
    if (running()) {
        ::kill(pid_, SIGKILL);
        (void)reap(kProcessDeadline);
    }
    if (pidfd_ >= 0) {
        ::close(pidfd_);
    }
}

std::optional<ExitStatus> RivetdProcess::reap(std::chrono::milliseconds deadline) {
    if (exit_ || pid_ <= 0) {
        return exit_;
    }
    exit_ = wait_for(pid_, pidfd_, Clock::now() + deadline);
    return exit_;
}

bool RivetdProcess::wait_listening(std::chrono::milliseconds deadline) {
    const auto until = Clock::now() + deadline;
    while (Clock::now() < until) {
        // Written atomically: if it exists, it is complete.
        if (fs::exists(ready_)) {
            const std::string text = slurp(ready_);
            const auto server = ready_value(text, "port");
            const auto metrics = ready_value(text, "metrics_port");
            if (!server || !metrics) {
                ADD_FAILURE() << "unexpected ready file " << ready_ << ":\n" << text;
                return false;
            }
            port_ = *server;
            metrics_port_ = *metrics;
            return true;
        }
        if (reap(std::chrono::milliseconds(0))) {
            return false;  // it exited instead
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}

bool RivetdProcess::wait_ready(std::chrono::milliseconds deadline) {
    const auto until = Clock::now() + deadline;
    if (!wait_listening(deadline)) {
        return false;
    }
    while (Clock::now() < until) {
        if (http_get(metrics_port_, "/readyz", std::chrono::seconds(2)).status == 200) {
            return true;
        }
        if (reap(std::chrono::milliseconds(0))) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}

std::optional<ExitStatus> RivetdProcess::stop(int signal, std::chrono::milliseconds deadline) {
    if (!running()) {
        return exit_;
    }
    ::kill(pid_, signal);
    if (const auto status = reap(deadline)) {
        return status;
    }
    ADD_FAILURE() << "rivetd did not exit within the deadline after signal " << signal << ": "
                  << describe();
    ::kill(pid_, SIGKILL);
    (void)reap(kProcessDeadline);
    return std::nullopt;
}

std::optional<ExitStatus> RivetdProcess::wait_exit(std::chrono::milliseconds deadline) {
    return reap(deadline);
}

std::string RivetdProcess::stderr_text() const {
    return slurp(stderr_);
}

std::string RivetdProcess::describe() const {
    std::string log = stderr_text();
    if (log.size() > 8192) {
        log = "...\n" + log.substr(log.size() - 8192);
    }
    return std::format("rivetd pid {} ({}), stderr:\n{}", pid_,
                       exit_ ? to_string(*exit_) : std::string("running"), log);
}

CommandOutput run_command(const std::string& binary, const std::vector<std::string>& args,
                          std::chrono::milliseconds deadline) {
    TempDir capture("rivet-system-cmd");
    CommandOutput out;
    const int pid = spawn(binary, args, capture / "stdout", capture / "stderr");
    const int pidfd = pid > 0 ? open_pidfd(pid) : -1;
    auto status = pid > 0 ? wait_for(pid, pidfd, Clock::now() + deadline) : std::nullopt;
    if (!status && pid > 0) {
        ADD_FAILURE() << binary << " did not finish within the deadline";
        ::kill(pid, SIGKILL);
        status = wait_for(pid, pidfd, Clock::now() + kProcessDeadline);
    }
    if (pidfd >= 0) {
        ::close(pidfd);
    }
    out.status = status.value_or(ExitStatus{});
    out.out = slurp(capture / "stdout");
    out.err = slurp(capture / "stderr");
    return out;
}

}  // namespace rivet::test
