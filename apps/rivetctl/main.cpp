// rivetctl: the command-line client for a running rivetd
// (docs/operations/rivetctl.md; `rivetctl --help`).

#include <cstdlib>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "cli/cli.hpp"

int main(int argc, char** argv) {
    std::vector<std::string> args;
    args.reserve(argc > 1 ? static_cast<std::size_t>(argc - 1) : 0);
    for (int i = 1; i < argc; ++i) {
        args.emplace_back(argv[i]);
    }
    rivet::cli::Io io{
        .in = std::cin,
        .out = std::cout,
        .err = std::cerr,
        .getenv = [](std::string_view name) -> std::optional<std::string> {
            // NOLINTNEXTLINE(concurrency-mt-unsafe): single-threaded at this point
            const char* value = std::getenv(std::string(name).c_str());
            return value != nullptr ? std::optional<std::string>(value) : std::nullopt;
        },
    };
    const int code = rivet::cli::run(args, io);
    std::cout.flush();
    return code;
}
