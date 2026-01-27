#pragma once

// Access control lists: which principal may perform which operation on which
// resource (docs/security/threat-model.md, "Authorization").
//
//   [orders_service]
//   topic_publish  = "orders, orders-*"
//   topic_consume  = "orders"
//   group_consume  = "billing"
//   group_commit   = "billing"
//   cluster        = "status, list_topics"
//
// Keys are topic_publish, topic_consume, topic_describe, topic_create,
// topic_delete, topic_alter, group_consume, group_commit, group_describe and
// cluster. A topic or group value is a comma-separated list of patterns: an
// exact name, a prefix ending in '*', or '*' alone for every name. The
// cluster value lists cluster operations. Anything not granted is denied.
//
// Every topic operation implies topic_describe on the same names, and
// group_consume and group_commit imply group_describe: a principal that may
// use a resource may also see it.

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

namespace rivet::security {

enum class ResourceKind : std::uint8_t { topic, group, cluster };

enum class Operation : std::uint8_t {
    publish,
    consume,
    describe,
    create,
    remove,  // "delete" in the ACL file
    alter,
    commit,
    status,
    list_topics,
};

[[nodiscard]] std::string_view to_string(ResourceKind kind) noexcept;
[[nodiscard]] std::string_view to_string(Operation operation) noexcept;

class AclSet {
  public:
    // invalid_argument naming the line of the first problem.
    [[nodiscard]] static Result<AclSet> parse(std::string_view text);

    // Whether `principal` may perform `operation` on the resource `name` of
    // `kind` (empty for the cluster).
    [[nodiscard]] bool allows(std::string_view principal, ResourceKind kind, std::string_view name,
                              Operation operation) const;

    // Whether `principal` holds `operation` on any resource of `kind`.
    [[nodiscard]] bool grants_any(std::string_view principal, ResourceKind kind,
                                  Operation operation) const;

    [[nodiscard]] std::size_t principals() const noexcept { return grants_.size(); }

  private:
    struct Pattern {
        std::string text;  // without the trailing '*'
        bool prefix = false;

        [[nodiscard]] bool matches(std::string_view name) const noexcept;
    };
    struct Grant {
        ResourceKind kind{};
        Operation operation{};
        std::vector<Pattern> patterns;  // empty for cluster grants
    };

    [[nodiscard]] bool holds(std::string_view principal, ResourceKind kind, std::string_view name,
                             Operation operation) const;

    std::map<std::string, std::vector<Grant>, std::less<>> grants_;
};

}  // namespace rivet::security
