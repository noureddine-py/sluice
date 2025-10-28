// rivetd: the Rivet server.
//
//   rivetd --config FILE            run until SIGINT/SIGTERM
//   rivetd --check-config FILE      validate a configuration and exit
//   rivetd --print-config-reference print the option reference (Markdown)
//
// Exit codes: 0 success, 2 usage error, 3 invalid configuration, 4 startup
// failure (for example the data directory is locked or damaged).

#include <cstdio>
#include <optional>
#include <string>
#include <string_view>

#include "config/settings.hpp"
#include "daemon/daemon.hpp"
#include "io/file_system.hpp"
#include "observability/log.hpp"

namespace {

constexpr int kExitUsage = 2;
constexpr int kExitConfig = 3;
constexpr int kExitStartup = 4;

void usage(std::FILE* out) {
    (void)std::fputs(
        "usage: rivetd --config FILE\n"
        "       rivetd --check-config FILE\n"
        "       rivetd --print-config-reference\n"
        "       rivetd --version\n",
        out);
}

std::optional<rivet::config::DaemonSettings> load(const std::string& path) {
    auto bytes =
        rivet::io::read_file(rivet::io::posix_file_system(), path, rivet::config::kMaxConfigBytes);
    if (!bytes.ok()) {
        (void)std::fprintf(stderr, "rivetd: cannot read %s: %s\n", path.c_str(),
                           bytes.error().to_string().c_str());
        return std::nullopt;
    }
    auto settings = rivet::config::load_settings_text(rivet::as_string_view(*bytes));
    if (!settings.ok()) {
        (void)std::fprintf(stderr, "rivetd: %s: %s\n", path.c_str(),
                           settings.error().message().c_str());
        return std::nullopt;
    }
    return std::move(settings).value();
}

}  // namespace

int main(int argc, char** argv) {
    const std::string_view cmd = argc >= 2 ? std::string_view(argv[1]) : std::string_view();
    if (argc == 2 && cmd == "--version") {
        (void)std::printf("rivetd %s\n", RIVET_VERSION);
        return 0;
    }
    if (argc == 2 && (cmd == "--help" || cmd == "-h")) {
        usage(stdout);
        return 0;
    }
    if (argc == 2 && cmd == "--print-config-reference") {
        const std::string ref = rivet::config::configuration_reference();
        (void)std::fwrite(ref.data(), 1, ref.size(), stdout);
        return 0;
    }
    if (argc != 3 || (cmd != "--config" && cmd != "--check-config")) {
        usage(stderr);
        return kExitUsage;
    }
    const std::optional<rivet::config::DaemonSettings> settings = load(argv[2]);
    if (!settings) {
        return kExitConfig;
    }
    if (cmd == "--check-config") {
        (void)std::printf("%s: ok\n", argv[2]);
        return 0;
    }
    auto daemon = rivet::daemon::Daemon::start(*settings);
    if (!daemon.ok()) {
        (void)std::fprintf(stderr, "rivetd: startup failed: %s\n",
                           daemon.error().to_string().c_str());
        return kExitStartup;
    }
    rivet::obs::log_info("rivetd_started",
                         {{"version", RIVET_VERSION}, {"data_dir", settings->data_dir}});
    (*daemon)->run_until_signal();
    return 0;
}
