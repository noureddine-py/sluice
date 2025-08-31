#pragma once

// Topic and consumer-group naming rules and per-topic configuration.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "storage/partition_log.hpp"

namespace rivet::catalog {

inline constexpr std::size_t kMaxNameLength = 200;
inline constexpr std::uint32_t kMaxPartitionsPerTopic = 1024;
inline constexpr std::size_t kMaxCommitMetadataBytes = 1024;

// Topic names: [A-Za-z0-9._-]{1,200}, excluding "." and "..". Names are
// never used as path components, but the rule keeps them printable and safe
// in logs, metrics labels and CLI output.
[[nodiscard]] Status validate_topic_name(std::string_view name);
// Group names follow the same rule.
[[nodiscard]] Status validate_group_name(std::string_view name);

struct TopicConfig {
    storage::Durability durability = storage::Durability::fsync;
    std::optional<std::int64_t> retention_ms = 7LL * 24 * 3600 * 1000;
    std::optional<std::uint64_t> retention_bytes{};
    std::uint64_t segment_bytes = 64ULL << 20U;
    std::int64_t segment_ms = 7LL * 24 * 3600 * 1000;
    std::uint32_t max_batch_bytes = 4U << 20U;

    [[nodiscard]] Status validate() const;
    [[nodiscard]] storage::PartitionConfig partition_config() const;
    [[nodiscard]] storage::RetentionPolicy retention_policy() const;

    friend bool operator==(const TopicConfig&, const TopicConfig&) = default;
};

enum class TopicState : std::uint8_t { active = 0, deleting = 1 };

struct TopicInfo {
    std::uint64_t id = 0;
    std::string name;
    std::uint32_t partitions = 0;
    TopicConfig config;
    TopicState state = TopicState::active;
    std::int64_t created_ms = 0;

    friend bool operator==(const TopicInfo&, const TopicInfo&) = default;
};

[[nodiscard]] std::string_view to_string(storage::Durability durability) noexcept;
[[nodiscard]] std::optional<storage::Durability> parse_durability(std::string_view s) noexcept;

}  // namespace rivet::catalog
