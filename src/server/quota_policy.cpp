#include "server/quota_policy.hpp"

#include <algorithm>
#include <format>
#include <set>
#include <tuple>

#include "base/try.hpp"
#include "config/settings.hpp"

namespace rivet::server {
namespace {

constexpr std::size_t kMaxTopicPatternSize = 200;
constexpr std::size_t kMaxPrincipalPatternSize = 64;

bool is_topic_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.'
           || c == '_' || c == '-';
}

bool is_principal_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
}

bool is_blank(char c) {
    return c == ' ' || c == '\t';
}

std::vector<std::string_view> fields_of(std::string_view line) {
    std::vector<std::string_view> fields;
    std::size_t i = 0;
    while (i < line.size()) {
        while (i < line.size() && is_blank(line[i])) {
            ++i;
        }
        const std::size_t start = i;
        while (i < line.size() && !is_blank(line[i])) {
            ++i;
        }
        if (i > start) {
            fields.push_back(line.substr(start, i - start));
        }
    }
    return fields;
}

Result<std::uint64_t> positive_size(std::string_view text, std::string_view what) {
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t bytes, config::parse_size(text));
    if (bytes == 0) {
        return make_error(ErrorCode::invalid_argument, "{} must be positive", what);
    }
    if (bytes > kMaxQuotaBytes) {
        return make_error(ErrorCode::invalid_argument, "{} {} is above the limit of {} bytes", what,
                          text, kMaxQuotaBytes);
    }
    return bytes;
}

}  // namespace

std::string_view to_string(QuotaScope scope) noexcept {
    return scope == QuotaScope::topic ? "topic" : "principal";
}

std::string_view to_string(QuotaDirection direction) noexcept {
    return direction == QuotaDirection::publish ? "publish" : "fetch";
}

Result<QuotaPolicy> QuotaPolicy::parse(std::string_view text) {
    if (text.size() > kMaxQuotaPolicyBytes) {
        return make_error(ErrorCode::invalid_argument, "the quota policy is {} bytes, above {}",
                          text.size(), kMaxQuotaPolicyBytes);
    }
    QuotaPolicy policy;
    std::set<std::tuple<std::size_t, std::string>> seen;
    std::size_t line_no = 0;
    while (!text.empty()) {
        ++line_no;
        const std::size_t end = text.find('\n');
        std::string_view line = text.substr(0, end);
        text = end == std::string_view::npos ? std::string_view{} : text.substr(end + 1);
        const auto fail = [line_no](std::string_view why) {
            return make_error(ErrorCode::invalid_argument, "line {}: {}", line_no, why);
        };
        if (const std::size_t hash = line.find('#'); hash != std::string_view::npos) {
            line = line.substr(0, hash);
        }
        if (std::ranges::any_of(line, [](char c) {
                return !is_blank(c) && (static_cast<unsigned char>(c) < 0x21 || c == 0x7f);
            })) {
            return fail("control characters are not allowed");
        }
        const std::vector<std::string_view> fields = fields_of(line);
        if (fields.empty()) {
            continue;
        }
        if (fields.size() != 4 && fields.size() != 6) {
            return fail("expected 'SCOPE PATTERN DIRECTION RATE [burst SIZE]'");
        }

        QuotaScope scope{};
        if (fields[0] == "topic") {
            scope = QuotaScope::topic;
        } else if (fields[0] == "principal") {
            scope = QuotaScope::principal;
        } else {
            return fail(std::format("unknown scope '{}'; use topic or principal", fields[0]));
        }

        const std::string_view pattern = fields[1];
        const bool prefix = pattern.ends_with('*');
        const std::string_view stem = prefix ? pattern.substr(0, pattern.size() - 1) : pattern;
        const bool topic = scope == QuotaScope::topic;
        const std::size_t max_size = topic ? kMaxTopicPatternSize : kMaxPrincipalPatternSize;
        const bool chars_ok = topic ? std::ranges::all_of(stem, is_topic_char)
                                    : std::ranges::all_of(stem, is_principal_char);
        if ((!prefix && stem.empty()) || stem.size() > max_size || !chars_ok) {
            return fail(std::format(
                "'{}' is not a {} name, a prefix ending in '*', or '*' alone ({} uses {}, at most "
                "{} characters)",
                pattern, to_string(scope), to_string(scope), topic ? "[A-Za-z0-9._-]" : "[a-z0-9_]",
                max_size));
        }

        QuotaDirection direction{};
        if (fields[2] == "publish") {
            direction = QuotaDirection::publish;
        } else if (fields[2] == "fetch") {
            direction = QuotaDirection::fetch;
        } else {
            return fail(std::format("unknown direction '{}'; use publish or fetch", fields[2]));
        }

        Result<std::uint64_t> rate = positive_size(fields[3], "the rate");
        if (!rate.ok()) {
            return fail(rate.error().message());
        }
        QuotaLimit limit{.bytes_per_second = *rate, .burst_bytes = *rate};
        if (fields.size() == 6) {
            if (fields[4] != "burst") {
                return fail(std::format("unknown field '{}'; the optional fifth field is 'burst'",
                                        fields[4]));
            }
            Result<std::uint64_t> burst = positive_size(fields[5], "the burst");
            if (!burst.ok()) {
                return fail(burst.error().message());
            }
            limit.burst_bytes = *burst;
        }

        const std::size_t index = slot(scope, direction);
        if (!seen.emplace(index, std::string(pattern)).second) {
            return fail(std::format("a second {} {} rule for '{}'", to_string(scope),
                                    to_string(direction), pattern));
        }
        RuleSet& set = policy.sets_.at(index);
        if (prefix) {
            set.prefixes.push_back({.stem = std::string(stem), .limit = limit});
        } else {
            set.exact.emplace(std::string(stem), limit);
        }
        ++policy.rules_;
    }
    for (RuleSet& set : policy.sets_) {
        std::ranges::stable_sort(set.prefixes, std::ranges::greater{},
                                 [](const PrefixRule& r) { return r.stem.size(); });
    }
    return policy;
}

std::optional<QuotaLimit> QuotaPolicy::limit(QuotaScope scope, QuotaDirection direction,
                                             std::string_view name) const {
    const RuleSet& set = sets_.at(slot(scope, direction));
    if (const auto exact = set.exact.find(name); exact != set.exact.end()) {
        return exact->second;
    }
    for (const PrefixRule& rule : set.prefixes) {
        if (name.starts_with(rule.stem)) {
            return rule.limit;
        }
    }
    return std::nullopt;
}

}  // namespace rivet::server
