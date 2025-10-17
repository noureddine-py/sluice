#pragma once

// Parser for rivetd's configuration file: sections and key = value lines.
//
//   # comment
//   [server]
//   port = 7400
//   listen_address = "127.0.0.1"   # optional quotes; inline comments allowed
//
// The grammar is deliberately small so it can be parsed strictly and fuzzed:
// one key per line, no line continuations, no includes, no interpolation.
// Keys are [a-z0-9_]+ and are addressed as "section.key". Duplicate keys,
// keys outside a section, malformed lines and oversized input are errors that
// name the line.

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

namespace rivet::config {

inline constexpr std::size_t kMaxConfigBytes = 1U << 20U;
inline constexpr std::size_t kMaxLineBytes = 4096;

struct ConfigEntry {
    std::string key;    // "section.key"
    std::string value;  // unquoted
    std::size_t line = 0;
};

// Entries in file order. Errors are invalid_argument with "line N: ..." in
// the message.
[[nodiscard]] Result<std::vector<ConfigEntry>> parse_config(std::string_view text);

}  // namespace rivet::config
