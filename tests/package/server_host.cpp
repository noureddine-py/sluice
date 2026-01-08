// rivet_test_server_host: runs programs against a real in-process server.
//
//   rivet_test_server_host -- CMD [ARG...] [-- CMD [ARG...]]...
//
// Starts a broker on a scratch data directory and a server on 127.0.0.1 with
// an ephemeral port, then runs each command in turn, as a child process with
// the host's standard streams. In every argument, "{server}" becomes
// 127.0.0.1:PORT and "{tmp}" the scratch directory. Exits with the status of
// the first command that fails (128 + N if it died of signal N), 0 if all
// succeed, 2 on a usage error and 3 if the server cannot start. The server is
// stopped and joined before the host exits.

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <spawn.h>
#include <string>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

#include "broker/broker.hpp"
#include "server/server.hpp"
#include "support/temp_dir.hpp"

extern char**
    environ;  // NOLINT(readability-redundant-declaration): POSIX, not in <unistd.h> as C++

namespace {

using Command = std::vector<std::string>;

std::string substitute(std::string text, const std::string& name, const std::string& value) {
    for (std::size_t at = text.find(name); at != std::string::npos;
         at = text.find(name, at + value.size())) {
        text.replace(at, name.size(), value);
    }
    return text;
}

int run(const Command& command) {
    std::vector<char*> argv;
    argv.reserve(command.size() + 1);
    for (const std::string& arg : command) {
        argv.push_back(const_cast<char*>(arg.c_str()));  // NOLINT: posix_spawn's signature
    }
    argv.push_back(nullptr);
    pid_t pid = 0;
    if (const int error = posix_spawnp(&pid, argv[0], nullptr, nullptr, argv.data(), environ);
        error != 0) {
        (void)std::fprintf(stderr, "server-host: cannot run %s: %s\n", argv[0],
                           std::strerror(error));
        return 127;
    }
    int status = 0;
    while (waitpid(pid, &status, 0) < 0) {
        if (errno != EINTR) {
            (void)std::fprintf(stderr, "server-host: waitpid: %s\n", std::strerror(errno));
            return 127;
        }
    }
    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    return WIFSIGNALED(status) ? 128 + WTERMSIG(status) : 127;
}

}  // namespace

int main(int argc, char** argv) {
    std::vector<Command> commands;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--") {
            commands.emplace_back();
        } else if (!commands.empty()) {
            commands.back().push_back(arg);
        } else {
            commands.clear();
            break;
        }
    }
    if (commands.empty() || commands.front().empty()) {
        (void)std::fprintf(stderr, "usage: %s -- CMD [ARG...] [-- CMD [ARG...]]...\n", argv[0]);
        return 2;
    }

    const rivet::test::TempDir tmp("rivet-server-host");
    rivet::broker::BrokerConfig broker_config;
    broker_config.data_dir = tmp / "data";
    broker_config.create_data_dir = true;
    broker_config.storage_threads = 2;
    rivet::broker::BrokerRecovery recovery;
    auto broker = rivet::broker::Broker::open(broker_config, rivet::system_clock(), recovery);
    if (!broker.ok()) {
        (void)std::fprintf(stderr, "server-host: broker: %s\n", broker.error().to_string().c_str());
        return 3;
    }
    (*broker)->start();
    rivet::server::ServerConfig server_config;
    server_config.port = 0;
    auto server = rivet::server::Server::create(server_config, **broker);
    if (!server.ok()) {
        (void)std::fprintf(stderr, "server-host: server: %s\n", server.error().to_string().c_str());
        (*broker)->shutdown();
        return 3;
    }
    (*server)->start();
    const std::string address = "127.0.0.1:" + std::to_string((*server)->port());

    int status = 0;
    for (Command& command : commands) {
        for (std::string& arg : command) {
            arg = substitute(substitute(arg, "{server}", address), "{tmp}", tmp.path().string());
        }
        (void)std::fprintf(stderr, "server-host: running %s\n", command.front().c_str());
        status = run(command);
        if (status != 0) {
            (void)std::fprintf(stderr, "server-host: %s exited with %d\n", command.front().c_str(),
                               status);
            break;
        }
    }
    (*server)->stop();
    (*broker)->shutdown();
    return status;
}
