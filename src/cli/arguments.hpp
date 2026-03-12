#pragma once

// Command-line parsing for rivetctl: options and positionals, and the value
// syntaxes the commands share. Every failure is invalid_argument with a
// message fit for the user; parsing never echoes a credential.

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

namespace rivet::cli {

struct OptionSpec {
    enum class Kind : std::uint8_t {
        flag,      // --yes
        value,     // --partitions 3, --partitions=3; at most once
        repeated,  // --header a=b --header c=d
    };

    std::string_view name;  // with the leading "--"
    Kind kind = Kind::flag;
    std::string_view value_name{};  // for help: "N", "DURATION"
    std::string_view help{};
};

struct Arguments {
    std::vector<std::string> positionals;
    std::set<std::string, std::less<>> flags;
    std::map<std::string, std::string, std::less<>> values;
    std::map<std::string, std::vector<std::string>, std::less<>> repeated;

    [[nodiscard]] bool has(std::string_view flag) const { return flags.contains(flag); }
    [[nodiscard]] std::optional<std::string> value(std::string_view option) const;
    [[nodiscard]] std::vector<std::string> all(std::string_view option) const;
};

// Parses `args` against `options`. "--name value" and "--name=value" are
// the same; "-h" is "--help"; after "--" everything is positional, so a
// value may start with '-'. Unknown options, a missing value, a value given
// to a flag and a repeated single-value option are errors.
[[nodiscard]] Result<Arguments> parse_arguments(std::span<const std::string> args,
                                                std::span<const OptionSpec> options);

struct ServerAddress {
    std::string host;
    std::uint16_t port = 0;
};

// "HOST:PORT", "[IPV6]:PORT", or "HOST" (port 7480).
[[nodiscard]] Result<ServerAddress> parse_server(std::string_view text);

// A positive duration in rivetd's syntax: 500ms, 5s, 2m, 1h, 7d.
[[nodiscard]] Result<std::chrono::milliseconds> parse_positive_duration(std::string_view what,
                                                                        std::string_view text);

// A non-negative integer that fits `max`.
[[nodiscard]] Result<std::uint64_t> parse_count(std::string_view what, std::string_view text,
                                                std::uint64_t max);

// "unlimited", or a positive duration (retention) / size (retention_bytes),
// as the wire encodes them: -1 for unlimited.
[[nodiscard]] Result<std::int64_t> parse_retention(std::string_view text);
[[nodiscard]] Result<std::int64_t> parse_retention_bytes(std::string_view text);
// A size in rivetd's syntax: 1048576, 64KiB, 1MiB, 1GiB.
[[nodiscard]] Result<std::uint64_t> parse_size_value(std::string_view what, std::string_view text);

// Where to start reading or to reset a group to:
//   earliest | latest | offset:N (or plain N) | time:T
// with T in milliseconds since the Unix epoch or "YYYY-MM-DDTHH:MM:SSZ".
struct StartSpec {
    enum class Kind : std::uint8_t { earliest, latest, offset, time };

    Kind kind = Kind::earliest;
    std::uint64_t offset = 0;
    std::int64_t time_ms = 0;
};
[[nodiscard]] Result<StartSpec> parse_start(std::string_view what, std::string_view text);

// "NAME=VALUE" for --header.
[[nodiscard]] Result<std::pair<std::string, std::string>> parse_header(std::string_view text);

}  // namespace rivet::cli
