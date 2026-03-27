#include "server.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <csignal>
#include <fcntl.h>
#include <format>
#include <fstream>
#include <netinet/in.h>
#include <poll.h>
#include <sstream>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <vector>

#include "base/try.hpp"

namespace rivet::bench {
namespace {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

std::string read_file(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::ostringstream out;
    out << in.rdbuf();
    return out.str();
}

std::optional<int> wait_exit(pid_t pid, Clock::time_point deadline) {
    for (;;) {
        int status = 0;
        const pid_t r = ::waitpid(pid, &status, WNOHANG);
        if (r == pid) {
            return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
        }
        if (Clock::now() >= deadline) {
            return std::nullopt;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

}  // namespace

Result<std::unique_ptr<SpawnedServer>> SpawnedServer::start(const SpawnOptions& options,
                                                            std::chrono::milliseconds deadline) {
    std::map<std::string, std::map<std::string, std::string>> settings{
        {"server", {{"listen_address", "\"127.0.0.1\""}, {"port", "0"}}},
        {"storage",
         {{"data_dir", "\"" + options.data_dir.string() + "\""},
          {"create_data_dir", options.create_data_dir ? "true" : "false"}}},
        {"metrics", {{"enabled", "true"}, {"listen_address", "\"127.0.0.1\""}, {"port", "0"}}},
        {"log", {{"level", "warn"}}},
    };
    for (const auto& [section, keys] : options.settings) {
        for (const auto& [key, value] : keys) {
            settings[section][key] = value;
        }
    }
    const fs::path base = options.data_dir.parent_path() / options.data_dir.filename();
    const fs::path config = fs::path(base.string() + ".rivetd.conf");
    const fs::path ready = fs::path(base.string() + ".ready");
    auto server = std::make_unique<SpawnedServer>();
    server->log_ = fs::path(base.string() + ".rivetd.log");
    {
        std::ofstream out(config, std::ios::trunc);
        for (const auto& [section, keys] : settings) {
            out << '[' << section << "]\n";
            for (const auto& [key, value] : keys) {
                out << key << " = " << value << '\n';
            }
        }
        if (!out) {
            return make_error(ErrorCode::io_error, "cannot write {}", config.string());
        }
    }
    std::error_code ignored;
    fs::remove(ready, ignored);

    std::vector<std::string> args{options.rivetd.string(), "--config", config.string(),
                                  "--ready-file", ready.string()};
    std::vector<char*> argv;
    argv.reserve(args.size() + 1);
    for (std::string& a : args) {
        argv.push_back(a.data());
    }
    argv.push_back(nullptr);
    const auto started = Clock::now();
    const pid_t pid = ::fork();
    if (pid < 0) {
        return make_error(ErrorCode::internal, "fork: {}",
                          std::error_code(errno, std::generic_category()).message());
    }
    if (pid == 0) {
        // Never outlive rivet-bench, even if it is killed.
        (void)::prctl(PR_SET_PDEATHSIG, SIGTERM);
        const int log = ::open(server->log_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        if (log >= 0) {
            (void)::dup2(log, 1);
            (void)::dup2(log, 2);
        }
        ::execv(argv[0], argv.data());
        ::_exit(127);
    }
    server->pid_ = pid;

    const auto until = started + deadline;
    while (!fs::exists(ready)) {
        if (const auto code = wait_exit(pid, Clock::now()); code) {
            server->pid_ = -1;
            return make_error(ErrorCode::unavailable,
                              "rivetd exited with {} before it was ready: {}", *code,
                              read_file(server->log_));
        }
        if (Clock::now() >= until) {
            return make_error(ErrorCode::timed_out, "rivetd was not ready within {} ms",
                              deadline.count());
        }
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    server->startup_ = Clock::now() - started;
    std::istringstream lines(read_file(ready));
    for (std::string line; std::getline(lines, line);) {
        if (line.starts_with("port=")) {
            server->port_ = static_cast<std::uint16_t>(std::stoul(line.substr(5)));
        } else if (line.starts_with("metrics_port=")) {
            server->metrics_port_ = static_cast<std::uint16_t>(std::stoul(line.substr(13)));
        }
    }
    if (server->port_ == 0) {
        return make_error(ErrorCode::internal, "{} names no port", ready.string());
    }
    return server;
}

Result<int> SpawnedServer::stop(int signal, std::chrono::milliseconds deadline) {
    if (pid_ <= 0) {
        return make_error(ErrorCode::invalid_argument, "rivetd is not running");
    }
    ::kill(pid_, signal);
    const auto code = wait_exit(pid_, Clock::now() + deadline);
    if (!code) {
        ::kill(pid_, SIGKILL);
        (void)wait_exit(pid_, Clock::now() + std::chrono::seconds(30));
        pid_ = -1;
        return make_error(ErrorCode::timed_out, "rivetd did not exit within {} ms after signal {}",
                          deadline.count(), signal);
    }
    pid_ = -1;
    return *code;
}

Status SpawnedServer::stop_cleanly(std::chrono::milliseconds deadline) {
    RIVET_ASSIGN_OR_RETURN(const int code, stop(SIGTERM, deadline));
    if (code == 0) {
        return {};
    }
    constexpr std::size_t kTail = 8192;
    std::string log = read_file(log_);
    if (log.size() > kTail) {
        log = "...\n" + log.substr(log.size() - kTail);
    }
    return make_error(ErrorCode::internal, "rivetd exited with {} after SIGTERM; {} ends:\n{}",
                      code, log_.string(), log);
}

SpawnedServer::~SpawnedServer() {
    if (pid_ > 0) {
        (void)stop(SIGTERM, std::chrono::seconds(30));
    }
}

Result<std::string> http_get(std::uint16_t port, const std::string& path) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return make_error(ErrorCode::io_error, "socket: {}",
                          std::error_code(errno, std::generic_category()).message());
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    timeval tv{.tv_sec = 5, .tv_usec = 0};
    (void)::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): the sockets API
    if (::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return make_error(ErrorCode::unavailable, "connect to port {}: {}", port,
                          std::error_code(errno, std::generic_category()).message());
    }
    const std::string request = "GET " + path + " HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n";
    (void)::send(fd, request.data(), request.size(), MSG_NOSIGNAL);
    std::string response;
    char buf[8192];
    for (ssize_t n = 0; (n = ::recv(fd, buf, sizeof(buf), 0)) > 0;) {
        response.append(buf, static_cast<std::size_t>(n));
    }
    ::close(fd);
    if (!response.starts_with("HTTP/1.") || response.substr(9, 3) != "200") {
        return make_error(ErrorCode::unavailable, "GET {}: {}", path,
                          response.substr(0, response.find('\r')));
    }
    const auto body = response.find("\r\n\r\n");
    return body == std::string::npos ? std::string() : response.substr(body + 4);
}

std::optional<double> metric_sum(const std::string& body, std::string_view name) {
    std::optional<double> total;
    std::istringstream lines(body);
    for (std::string line; std::getline(lines, line);) {
        if (!line.starts_with(name) || line.size() <= name.size()
            || (line[name.size()] != ' ' && line[name.size()] != '{')) {
            continue;
        }
        const auto space = line.rfind(' ');
        total = total.value_or(0) + std::stod(line.substr(space + 1));
    }
    return total;
}

}  // namespace rivet::bench
