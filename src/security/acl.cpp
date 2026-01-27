#include "security/acl.hpp"

#include <algorithm>
#include <array>
#include <format>

#include "base/try.hpp"
#include "config/config_file.hpp"

namespace rivet::security {
namespace {

// Topic and group names allow [A-Za-z0-9._-] (delivery.md section 14).
bool is_name_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.'
           || c == '_' || c == '-';
}

struct KeySpec {
    std::string_view key;
    ResourceKind kind;
    Operation operation;
};

constexpr std::array kResourceKeys{
    KeySpec{"topic_publish", ResourceKind::topic, Operation::publish},
    KeySpec{"topic_consume", ResourceKind::topic, Operation::consume},
    KeySpec{"topic_describe", ResourceKind::topic, Operation::describe},
    KeySpec{"topic_create", ResourceKind::topic, Operation::create},
    KeySpec{"topic_delete", ResourceKind::topic, Operation::remove},
    KeySpec{"topic_alter", ResourceKind::topic, Operation::alter},
    KeySpec{"group_consume", ResourceKind::group, Operation::consume},
    KeySpec{"group_commit", ResourceKind::group, Operation::commit},
    KeySpec{"group_describe", ResourceKind::group, Operation::describe},
};

// Splits a comma-separated list, trimming spaces; empty items are errors.
Result<std::vector<std::string_view>> split_list(std::string_view value) {
    std::vector<std::string_view> items;
    while (true) {
        const std::size_t comma = value.find(',');
        std::string_view item = value.substr(0, comma);
        const std::size_t first = item.find_first_not_of(' ');
        const std::size_t last = item.find_last_not_of(' ');
        if (first == std::string_view::npos) {
            return make_error(ErrorCode::invalid_argument, "empty item in list");
        }
        items.push_back(item.substr(first, last - first + 1));
        if (comma == std::string_view::npos) {
            return items;
        }
        value = value.substr(comma + 1);
    }
}

}  // namespace

std::string_view to_string(ResourceKind kind) noexcept {
    switch (kind) {
        case ResourceKind::topic:
            return "topic";
        case ResourceKind::group:
            return "group";
        case ResourceKind::cluster:
            return "cluster";
    }
    return "unknown";
}

std::string_view to_string(Operation operation) noexcept {
    switch (operation) {
        case Operation::publish:
            return "publish";
        case Operation::consume:
            return "consume";
        case Operation::describe:
            return "describe";
        case Operation::create:
            return "create";
        case Operation::remove:
            return "delete";
        case Operation::alter:
            return "alter";
        case Operation::commit:
            return "commit";
        case Operation::status:
            return "status";
        case Operation::list_topics:
            return "list_topics";
    }
    return "unknown";
}

bool AclSet::Pattern::matches(std::string_view name) const noexcept {
    return prefix ? name.starts_with(text) : name == text;
}

Result<AclSet> AclSet::parse(std::string_view text) {
    RIVET_ASSIGN_OR_RETURN(const std::vector<config::ConfigEntry> entries,
                           config::parse_config(text));
    AclSet acl;
    for (const config::ConfigEntry& entry : entries) {
        const std::size_t dot = entry.key.find('.');
        const std::string principal = entry.key.substr(0, dot);
        const std::string_view key = std::string_view(entry.key).substr(dot + 1);
        const auto fail = [&entry](std::string_view why) {
            return make_error(ErrorCode::invalid_argument, "line {}: {}", entry.line, why);
        };
        Result<std::vector<std::string_view>> items = split_list(entry.value);
        if (!items.ok()) {
            return fail(items.error().message());
        }
        if (principal.size() > 64) {
            return fail("principal names are at most 64 characters");
        }
        std::vector<Grant>& grants = acl.grants_[principal];
        if (key == "cluster") {
            for (const std::string_view item : *items) {
                if (item == "status") {
                    grants.push_back({.kind = ResourceKind::cluster,
                                      .operation = Operation::status,
                                      .patterns = {}});
                } else if (item == "list_topics") {
                    grants.push_back({.kind = ResourceKind::cluster,
                                      .operation = Operation::list_topics,
                                      .patterns = {}});
                } else {
                    return fail(std::format(
                        "unknown cluster operation '{}'; use status or list_topics", item));
                }
            }
            continue;
        }
        const auto spec = std::ranges::find(kResourceKeys, key, &KeySpec::key);
        if (spec == kResourceKeys.end()) {
            return fail(std::format("unknown key '{}'", key));
        }
        Grant grant{.kind = spec->kind, .operation = spec->operation, .patterns = {}};
        for (const std::string_view item : *items) {
            const bool prefix = item.ends_with('*');
            const std::string_view stem = prefix ? item.substr(0, item.size() - 1) : item;
            if ((!prefix && stem.empty()) || stem.size() > 200
                || !std::ranges::all_of(stem, is_name_char)) {
                return fail(
                    std::format("'{}' is not a name, a prefix ending in '*', or '*' alone", item));
            }
            grant.patterns.push_back({.text = std::string(stem), .prefix = prefix});
        }
        grants.push_back(std::move(grant));
    }
    return acl;
}

bool AclSet::holds(std::string_view principal, ResourceKind kind, std::string_view name,
                   Operation operation) const {
    const auto found = grants_.find(principal);
    if (found == grants_.end()) {
        return false;
    }
    return std::ranges::any_of(found->second, [&](const Grant& grant) {
        if (grant.kind != kind || grant.operation != operation) {
            return false;
        }
        if (kind == ResourceKind::cluster) {
            return true;
        }
        return std::ranges::any_of(grant.patterns,
                                   [name](const Pattern& p) { return p.matches(name); });
    });
}

bool AclSet::allows(std::string_view principal, ResourceKind kind, std::string_view name,
                    Operation operation) const {
    if (holds(principal, kind, name, operation)) {
        return true;
    }
    if (operation != Operation::describe) {
        return false;
    }
    // Using a resource implies seeing it.
    switch (kind) {
        case ResourceKind::topic:
            return std::ranges::any_of(
                std::array{Operation::publish, Operation::consume, Operation::create,
                           Operation::remove, Operation::alter},
                [&](Operation implied) { return holds(principal, kind, name, implied); });
        case ResourceKind::group:
            return holds(principal, kind, name, Operation::consume)
                   || holds(principal, kind, name, Operation::commit);
        case ResourceKind::cluster:
            return false;
    }
    return false;
}

bool AclSet::grants_any(std::string_view principal, ResourceKind kind, Operation operation) const {
    const auto found = grants_.find(principal);
    if (found == grants_.end()) {
        return false;
    }
    return std::ranges::any_of(found->second, [&](const Grant& grant) {
        return grant.kind == kind && grant.operation == operation
               && (kind == ResourceKind::cluster || !grant.patterns.empty());
    });
}

}  // namespace rivet::security
