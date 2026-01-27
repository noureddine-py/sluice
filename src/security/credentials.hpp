#pragma once

// The credentials file: which token digests authenticate which principals
// (docs/security/threat-model.md, "Credentials").
//
//   # one section per principal; names use [a-z0-9_], at most 64 characters
//   [orders_service]
//   token_sha256 = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
//   expires_at = "2027-01-01T00:00:00Z"   # optional; UTC, RFC 3339
//
// The file holds digests, never tokens. It is parsed with the configuration
// file's strict grammar; unknown keys, a missing digest, a digest shared by
// two principals and malformed timestamps are errors naming the line.

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "security/token.hpp"

namespace rivet::security {

inline constexpr std::size_t kMaxPrincipalNameSize = 64;

struct Credential {
    std::string principal;
    Sha256 token_sha256{};
    std::optional<std::int64_t> expires_at_ms;  // milliseconds since the Unix epoch
};

class CredentialSet {
  public:
    // invalid_argument naming the line of the first problem.
    [[nodiscard]] static Result<CredentialSet> parse(std::string_view text);

    // The credential whose digest is `digest`, or nullptr. Every entry is
    // compared in constant time and the scan never stops early, so timing
    // reveals neither which entry matched nor how close a guess came.
    [[nodiscard]] const Credential* find(const Sha256& digest) const noexcept;

    [[nodiscard]] std::size_t size() const noexcept { return credentials_.size(); }

  private:
    std::vector<Credential> credentials_;
};

// Parses "YYYY-MM-DDTHH:MM:SSZ" into milliseconds since the Unix epoch. Only
// UTC ("Z") and whole seconds are accepted. invalid_argument otherwise.
[[nodiscard]] Result<std::int64_t> parse_utc_timestamp(std::string_view text);

}  // namespace rivet::security
