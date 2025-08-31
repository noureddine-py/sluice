#include "catalog/topic.hpp"

#include <algorithm>

#include "base/try.hpp"
#include "record/batch_format.hpp"

namespace rivet::catalog {
namespace {

Status validate_name(std::string_view kind, std::string_view name) {
    if (name.empty() || name.size() > kMaxNameLength) {
        return make_error(ErrorCode::invalid_argument, "{} name must be 1 to {} characters", kind,
                          kMaxNameLength);
    }
    if (name == "." || name == "..") {
        return make_error(ErrorCode::invalid_argument, "{} name '{}' is reserved", kind, name);
    }
    const auto bad = std::find_if_not(name.begin(), name.end(), [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
               || c == '.' || c == '_' || c == '-';
    });
    if (bad != name.end()) {
        return make_error(ErrorCode::invalid_argument,
                          "{} name contains invalid character at position {}; allowed: "
                          "letters, digits, '.', '_', '-'",
                          kind, bad - name.begin());
    }
    return {};
}

}  // namespace

Status validate_topic_name(std::string_view name) {
    return validate_name("topic", name);
}

Status validate_group_name(std::string_view name) {
    return validate_name("group", name);
}

Status TopicConfig::validate() const {
    RIVET_TRY(partition_config().validate());
    if (retention_ms && *retention_ms <= 0) {
        return make_error(ErrorCode::invalid_argument, "retention_ms must be positive");
    }
    if (retention_bytes && *retention_bytes == 0) {
        return make_error(ErrorCode::invalid_argument, "retention_bytes must be positive");
    }
    if (max_batch_bytes < 1024 || max_batch_bytes > record::BatchLimits::kMaxBatchBytesCap) {
        return make_error(ErrorCode::invalid_argument, "max_batch_bytes must be in [1024, {}]",
                          record::BatchLimits::kMaxBatchBytesCap);
    }
    return {};
}

storage::PartitionConfig TopicConfig::partition_config() const {
    return storage::PartitionConfig{
        .segment_bytes = segment_bytes,
        .segment_ms = segment_ms,
        .index_interval_bytes = storage::kDefaultIndexIntervalBytes,
        .durability = durability,
    };
}

storage::RetentionPolicy TopicConfig::retention_policy() const {
    return storage::RetentionPolicy{.retention_ms = retention_ms,
                                    .retention_bytes = retention_bytes};
}

std::string_view to_string(storage::Durability durability) noexcept {
    switch (durability) {
        case storage::Durability::fsync:
            return "fsync";
        case storage::Durability::os_buffered:
            return "os-buffered";
    }
    return "unknown";
}

std::optional<storage::Durability> parse_durability(std::string_view s) noexcept {
    if (s == "fsync") {
        return storage::Durability::fsync;
    }
    if (s == "os-buffered") {
        return storage::Durability::os_buffered;
    }
    return std::nullopt;
}

}  // namespace rivet::catalog
