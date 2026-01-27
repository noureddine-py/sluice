#include "security/credentials.hpp"

#include <chrono>
#include <format>
#include <map>

#include "base/try.hpp"
#include "config/config_file.hpp"

namespace rivet::security {
namespace {

Error at_line(std::size_t line, const Error& error) {
    return Error(ErrorCode::invalid_argument, std::format("line {}: {}", line, error.message()));
}

Result<int> digits(std::string_view text, std::size_t from, std::size_t count) {
    int value = 0;
    for (std::size_t i = from; i < from + count; ++i) {
        const char c = text[i];
        if (c < '0' || c > '9') {
            return make_error(ErrorCode::invalid_argument, "'{}' is not YYYY-MM-DDTHH:MM:SSZ",
                              text);
        }
        value = value * 10 + (c - '0');
    }
    return value;
}

}  // namespace

Result<std::int64_t> parse_utc_timestamp(std::string_view text) {
    // 0123456789...
    // YYYY-MM-DDTHH:MM:SSZ
    if (text.size() != 20 || text[4] != '-' || text[7] != '-' || text[10] != 'T' || text[13] != ':'
        || text[16] != ':' || text[19] != 'Z') {
        return make_error(ErrorCode::invalid_argument,
                          "'{}' is not a UTC timestamp of the form YYYY-MM-DDTHH:MM:SSZ", text);
    }
    RIVET_ASSIGN_OR_RETURN(const int year, digits(text, 0, 4));
    RIVET_ASSIGN_OR_RETURN(const int month, digits(text, 5, 2));
    RIVET_ASSIGN_OR_RETURN(const int day, digits(text, 8, 2));
    RIVET_ASSIGN_OR_RETURN(const int hour, digits(text, 11, 2));
    RIVET_ASSIGN_OR_RETURN(const int minute, digits(text, 14, 2));
    RIVET_ASSIGN_OR_RETURN(const int second, digits(text, 17, 2));
    const std::chrono::year_month_day date{std::chrono::year(year),
                                           std::chrono::month(static_cast<unsigned>(month)),
                                           std::chrono::day(static_cast<unsigned>(day))};
    if (!date.ok() || hour > 23 || minute > 59 || second > 59) {
        return make_error(ErrorCode::invalid_argument, "'{}' is not a valid date and time", text);
    }
    const auto at = std::chrono::sys_days(date) + std::chrono::hours(hour)
                    + std::chrono::minutes(minute) + std::chrono::seconds(second);
    return std::chrono::duration_cast<std::chrono::milliseconds>(at.time_since_epoch()).count();
}

Result<CredentialSet> CredentialSet::parse(std::string_view text) {
    RIVET_ASSIGN_OR_RETURN(const std::vector<config::ConfigEntry> entries,
                           config::parse_config(text));
    std::map<std::string, Credential, std::less<>> by_principal;
    std::map<std::string, std::size_t, std::less<>> first_line;
    for (const config::ConfigEntry& entry : entries) {
        const std::size_t dot = entry.key.find('.');
        const std::string principal = entry.key.substr(0, dot);
        const std::string_view key = std::string_view(entry.key).substr(dot + 1);
        if (principal.size() > kMaxPrincipalNameSize) {
            return make_error(ErrorCode::invalid_argument,
                              "line {}: principal names are at most {} characters", entry.line,
                              kMaxPrincipalNameSize);
        }
        Credential& credential = by_principal[principal];
        credential.principal = principal;
        first_line.try_emplace(principal, entry.line);
        if (key == "token_sha256") {
            Result<Sha256> digest = sha256_from_hex(entry.value);
            if (!digest.ok()) {
                return at_line(entry.line, digest.error());
            }
            credential.token_sha256 = *digest;
        } else if (key == "expires_at") {
            Result<std::int64_t> expires = parse_utc_timestamp(entry.value);
            if (!expires.ok()) {
                return at_line(entry.line, expires.error());
            }
            credential.expires_at_ms = *expires;
        } else {
            return make_error(ErrorCode::invalid_argument,
                              "line {}: unknown key '{}'; a credential has token_sha256 and an "
                              "optional expires_at",
                              entry.line, key);
        }
    }
    // The parser rejects a repeated key, so a principal's digest is set at
    // most once; it may still be missing.
    std::map<std::string, std::string, std::less<>> owner_of_digest;
    CredentialSet set;
    for (auto& [principal, credential] : by_principal) {
        if (credential.token_sha256 == Sha256{}) {
            return make_error(ErrorCode::invalid_argument, "line {}: [{}] has no token_sha256",
                              first_line[principal], principal);
        }
        const auto [owner, inserted] =
            owner_of_digest.try_emplace(to_hex(credential.token_sha256), principal);
        if (!inserted) {
            return make_error(ErrorCode::invalid_argument,
                              "[{}] and [{}] have the same token_sha256", owner->second, principal);
        }
        set.credentials_.push_back(std::move(credential));
    }
    return set;
}

const Credential* CredentialSet::find(const Sha256& digest) const noexcept {
    const Credential* match = nullptr;
    for (const Credential& credential : credentials_) {
        // No early exit: compare against every entry.
        if (equal_digests(credential.token_sha256, digest)) {
            match = &credential;
        }
    }
    return match;
}

}  // namespace rivet::security
