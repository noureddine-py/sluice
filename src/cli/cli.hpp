#pragma once

// rivetctl, the command-line client for a running rivetd
// (docs/operations/rivetctl.md). A library with a thin main() so that tests
// run commands in-process with their own streams and environment.
//
// Conventions:
//   * results go to `out`, diagnostics and errors to `err`;
//   * --json makes results (and errors) machine-readable: one JSON
//     document per command, or one JSON object per line for `consume`;
//   * destructive commands (topic delete, group reset) need --yes;
//   * credentials come from --token-file or RIVET_TOKEN, never the command
//     line, and never appear in output;
//   * every command is bounded by --timeout.

#include <functional>
#include <iosfwd>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

namespace rivet::cli {

// Stable exit codes; scripts rely on them.
enum ExitCode : int {
    kExitOk = 0,              // the command did what was asked
    kExitFailed = 1,          // the server refused the request (unknown topic, bad value, ...)
    kExitUsage = 2,           // bad command line, or a destructive command without --yes
    kExitUnreachable = 3,     // no usable connection to the server
    kExitTimedOut = 4,        // --timeout passed before the request was answered or sent
    kExitDenied = 5,          // not authenticated, or not permitted
    kExitOutcomeUnknown = 6,  // sent, but no answer: it may or may not have been applied
};

struct Io {
    std::istream& in;
    std::ostream& out;
    std::ostream& err;
    // Looks up an environment variable (RIVET_SERVER, RIVET_TOKEN).
    std::function<std::optional<std::string>(std::string_view)> getenv;
};

// Runs one command line, without the program name, and returns its exit
// code. Never throws for bad input or failed requests.
[[nodiscard]] int run(std::span<const std::string> args, Io& io);

// The exit code for a failed request with `code`.
[[nodiscard]] ExitCode exit_code_for(ErrorCode code) noexcept;

}  // namespace rivet::cli
