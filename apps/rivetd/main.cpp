// rivetd: the Rivet server.
//
//   rivetd --config FILE [--ready-file PATH]
//                                   run until SIGINT/SIGTERM; with --ready-file,
//                                   once both listeners are bound write
//                                   "port=N\nmetrics_port=M\npid=P\n" to PATH
//                                   atomically, so supervisors and tests need
//                                   not parse the log
//   rivetd --check-config FILE      validate a configuration and exit
//   rivetd --print-config-reference print the option reference (Markdown)
//   rivetd --generate-credential NAME
//                                   print a new token and its credentials-file entry
//
// Exit codes: 0 success, 2 usage error, 3 invalid configuration, 4 startup
// failure (for example the data directory is locked or damaged).

#include <cstdio>
#include <format>
#include <optional>
#include <string>
#include <string_view>
#include <unistd.h>

#include "config/settings.hpp"
#include "daemon/daemon.hpp"
#include "io/file_system.hpp"
#include "observability/log.hpp"
#include "security/credentials.hpp"
#include "security/token.hpp"

namespace {

constexpr int kExitUsage = 2;
constexpr int kExitConfig = 3;
constexpr int kExitStartup = 4;

void usage(std::FILE* out) {
    (void)std::fputs(
        "usage: rivetd --config FILE [--ready-file PATH]\n"
        "       rivetd --check-config FILE\n"
        "       rivetd --print-config-reference\n"
        "       rivetd --generate-credential NAME\n"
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

// Prints a fresh token on the first line of stdout and the credentials-file
// entry for it after; the token itself is never written anywhere else.
int generate_credential(std::string_view name) {
    const bool valid_name = !name.empty() && name.size() <= rivet::security::kMaxPrincipalNameSize
                            && name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_")
                                   == std::string_view::npos;
    if (!valid_name) {
        (void)std::fprintf(stderr, "rivetd: principal names are 1 to %zu characters of [a-z0-9_]\n",
                           rivet::security::kMaxPrincipalNameSize);
        return kExitUsage;
    }
    const auto token = rivet::security::generate_token();
    const auto digest = token.ok() ? rivet::security::sha256(rivet::as_bytes(*token))
                                   : rivet::Result<rivet::security::Sha256>(token.error());
    if (!digest.ok()) {
        (void)std::fprintf(stderr, "rivetd: %s\n", digest.error().to_string().c_str());
        return kExitStartup;
    }
    (void)std::fprintf(stderr,
                       "rivetd: the token below is shown only once; give it to the client. Add "
                       "the section after it to the credentials file, then send rivetd SIGHUP.\n");
    (void)std::printf("%s\n\n[%.*s]\ntoken_sha256 = \"%s\"\n", token->c_str(),
                      static_cast<int>(name.size()), name.data(),
                      rivet::security::to_hex(*digest).c_str());
    return 0;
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
    if (argc == 3 && cmd == "--generate-credential") {
        return generate_credential(argv[2]);
    }
    const bool with_ready_file =
        argc == 5 && cmd == "--config" && std::string_view(argv[3]) == "--ready-file";
    if ((argc != 3 && !with_ready_file) || (cmd != "--config" && cmd != "--check-config")) {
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
    if (with_ready_file) {
        const std::string ready =
            std::format("port={}\nmetrics_port={}\npid={}\n", (*daemon)->port(),
                        (*daemon)->metrics_port(), ::getpid());
        if (auto written = rivet::io::write_file_atomically(rivet::io::posix_file_system(), argv[4],
                                                            rivet::as_bytes(ready));
            !written.ok()) {
            (void)std::fprintf(stderr, "rivetd: cannot write ready file: %s\n",
                               written.error().to_string().c_str());
            (*daemon)->stop();
            return kExitStartup;
        }
    }
    (*daemon)->run_until_signal();
    return 0;
}
