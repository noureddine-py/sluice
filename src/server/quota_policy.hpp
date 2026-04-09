#pragma once

// The quota policy file (quotas.policy_file): byte-rate limits for topics
// and principals, owned by the operator and reloaded on SIGHUP (ADR 0008,
// docs/security/threat-model.md section 8).
//
//   # scope     pattern       direction  rate      [burst SIZE]
//   topic       orders        publish    10MiB
//   topic       telemetry-*   publish    50MiB     burst 100MiB
//   topic       telemetry-*   fetch      200MiB
//   principal   analytics     fetch      100MiB
//   principal   *             publish    20MiB
//
// One rule per line, fields separated by spaces or tabs; '#' starts a
// comment. The scope is `topic` or `principal`, the direction `publish` or
// `fetch`. A pattern is an exact name, a prefix ending in '*', or '*' alone;
// topic names use [A-Za-z0-9._-] (at most 200 characters), principal names
// [a-z0-9_] (at most 64). A rate is bytes per second, written as a size
// (`1048576`, `512KiB`, `10MiB`, `1GiB`); the burst, the most a bucket can
// save up, defaults to one second of the rate.
//
// A rule's limit applies to each matching topic or principal separately:
// `telemetry-*` gives every telemetry topic its own bucket, not one shared by
// all of them. When several rules match a name, the most specific one
// decides: an exact name, then the longest prefix, then '*'. Two rules with
// the same scope, pattern and direction are an error, as are unknown
// fields; every error names its line.

#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

namespace rivet::server {

enum class QuotaScope : std::uint8_t { topic, principal };
enum class QuotaDirection : std::uint8_t { publish, fetch };

[[nodiscard]] std::string_view to_string(QuotaScope scope) noexcept;
[[nodiscard]] std::string_view to_string(QuotaDirection direction) noexcept;

inline constexpr std::size_t kMaxQuotaPolicyBytes = 1U << 20U;
// A bucket of at most 1 TiB/s and 1 TiB keeps the token arithmetic exact in
// a double.
inline constexpr std::uint64_t kMaxQuotaBytes = 1ULL << 40U;

struct QuotaLimit {
    std::uint64_t bytes_per_second = 0;
    std::uint64_t burst_bytes = 0;

    friend bool operator==(const QuotaLimit&, const QuotaLimit&) = default;
};

class QuotaPolicy {
  public:
    // invalid_argument naming the line of the first problem.
    [[nodiscard]] static Result<QuotaPolicy> parse(std::string_view text);

    // The limit of the most specific rule for `name`, if any rule matches.
    [[nodiscard]] std::optional<QuotaLimit> limit(QuotaScope scope, QuotaDirection direction,
                                                  std::string_view name) const;

    [[nodiscard]] std::size_t rules() const noexcept { return rules_; }
    [[nodiscard]] bool empty() const noexcept { return rules_ == 0; }

  private:
    struct PrefixRule {
        std::string stem;  // without the trailing '*'; empty for '*'
        QuotaLimit limit;
    };
    struct RuleSet {
        std::map<std::string, QuotaLimit, std::less<>> exact;
        std::vector<PrefixRule> prefixes;  // longest stem first
    };

    [[nodiscard]] static std::size_t slot(QuotaScope scope, QuotaDirection direction) noexcept {
        return (static_cast<std::size_t>(scope) * 2) + static_cast<std::size_t>(direction);
    }

    std::array<RuleSet, 4> sets_{};
    std::size_t rules_ = 0;
};

}  // namespace rivet::server
