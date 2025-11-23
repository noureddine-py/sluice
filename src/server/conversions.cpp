#include "server/conversions.hpp"

#include <algorithm>
#include <optional>
#include <tuple>
#include <utility>

#include "base/assert.hpp"
#include "base/checked.hpp"
#include "base/try.hpp"

namespace rivet::server {

// The protocol duplicates these catalog limits because the client SDK links
// the protocol library without the catalog. This is where both are visible.
static_assert(protocol::kMaxNameSize == catalog::kMaxNameLength);
static_assert(protocol::kMaxPartitionsPerTopic == catalog::kMaxPartitionsPerTopic);
static_assert(protocol::kMaxCommitMetadataSize == catalog::kMaxCommitMetadataBytes);

namespace {

[[noreturn]] void invalid_enum(const char* what) noexcept {
    detail::assertion_failed("enum value in range", what, __FILE__, __LINE__);
}

Result<std::int64_t> retention_to_wire(std::optional<std::uint64_t> value, const char* field) {
    if (!value) {
        return protocol::kUnlimited;
    }
    const std::optional<std::int64_t> wire = checked_cast<std::int64_t>(*value);
    if (!wire) {
        return make_error(ErrorCode::internal, "{} {} cannot be represented on the wire", field,
                          *value);
    }
    return *wire;
}

}  // namespace

storage::Durability to_storage(protocol::Durability durability) noexcept {
    switch (durability) {
        case protocol::Durability::fsync:
            return storage::Durability::fsync;
        case protocol::Durability::os_buffered:
            return storage::Durability::os_buffered;
    }
    invalid_enum("protocol::Durability");
}

protocol::Durability to_wire(storage::Durability durability) noexcept {
    switch (durability) {
        case storage::Durability::fsync:
            return protocol::Durability::fsync;
        case storage::Durability::os_buffered:
            return protocol::Durability::os_buffered;
    }
    invalid_enum("storage::Durability");
}

protocol::PartitionState to_wire(storage::PartitionState state) noexcept {
    switch (state) {
        case storage::PartitionState::healthy:
            return protocol::PartitionState::healthy;
        case storage::PartitionState::failed:
            return protocol::PartitionState::failed;
    }
    invalid_enum("storage::PartitionState");
}

protocol::AckLevel to_wire(broker::AckLevel level) noexcept {
    switch (level) {
        case broker::AckLevel::durable:
            return protocol::AckLevel::durable;
        case broker::AckLevel::written:
            return protocol::AckLevel::written;
    }
    invalid_enum("broker::AckLevel");
}

broker::OffsetQuery to_broker(protocol::OffsetQuery query) noexcept {
    switch (query) {
        case protocol::OffsetQuery::earliest:
            return broker::OffsetQuery::earliest;
        case protocol::OffsetQuery::latest:
            return broker::OffsetQuery::latest;
        case protocol::OffsetQuery::timestamp:
            return broker::OffsetQuery::timestamp;
    }
    invalid_enum("protocol::OffsetQuery");
}

catalog::TopicConfig to_catalog(const protocol::TopicConfigOverrides& overrides,
                                const catalog::TopicConfig& defaults) {
    catalog::TopicConfig config = defaults;
    if (overrides.durability) {
        config.durability = to_storage(*overrides.durability);
    }
    // Decoding guarantees retention values are kUnlimited or positive.
    if (overrides.retention_ms) {
        config.retention_ms = overrides.retention_ms;
        if (*overrides.retention_ms == protocol::kUnlimited) {
            config.retention_ms.reset();
        }
    }
    if (overrides.retention_bytes) {
        config.retention_bytes = *overrides.retention_bytes == protocol::kUnlimited
                                     ? std::nullopt
                                     : std::optional<std::uint64_t>(
                                           static_cast<std::uint64_t>(*overrides.retention_bytes));
    }
    if (overrides.segment_bytes) {
        config.segment_bytes = *overrides.segment_bytes;
    }
    if (overrides.segment_ms) {
        config.segment_ms = *overrides.segment_ms;
    }
    if (overrides.max_batch_bytes) {
        config.max_batch_bytes = *overrides.max_batch_bytes;
    }
    return config;
}

Result<protocol::TopicConfig> to_wire(const catalog::TopicConfig& config) {
    RIVET_ASSIGN_OR_RETURN(const std::int64_t retention_bytes,
                           retention_to_wire(config.retention_bytes, "retention_bytes"));
    return protocol::TopicConfig{
        .durability = to_wire(config.durability),
        .retention_ms = config.retention_ms.value_or(protocol::kUnlimited),
        .retention_bytes = retention_bytes,
        .segment_bytes = config.segment_bytes,
        .segment_ms = config.segment_ms,
        .max_batch_bytes = config.max_batch_bytes,
    };
}

Result<protocol::TopicDescription> to_wire(const broker::TopicDescription& description) {
    RIVET_ASSIGN_OR_RETURN(protocol::TopicConfig config, to_wire(description.info.config));
    protocol::TopicDescription out{.topic_id = description.info.id,
                                   .name = description.info.name,
                                   .config = config,
                                   .partitions = {}};
    out.partitions.reserve(description.partitions.size());
    for (const broker::PartitionStatus& p : description.partitions) {
        out.partitions.push_back(protocol::PartitionStatus{
            .index = p.index,
            .log_start_offset = p.offsets.log_start_offset,
            .high_watermark = p.offsets.high_watermark,
            .state = to_wire(p.state),
            .size_bytes = p.size_bytes,
        });
    }
    return out;
}

Result<protocol::JoinGroupResponse> to_wire(const consumer::JoinResult& join) {
    const std::optional<std::uint32_t> session_timeout_ms =
        checked_cast<std::uint32_t>(join.session_timeout.count());
    if (!session_timeout_ms) {
        return make_error(ErrorCode::internal, "session timeout {} ms cannot be represented",
                          join.session_timeout.count());
    }
    protocol::JoinGroupResponse out{.member_id = join.member_id,
                                    .generation = join.generation,
                                    .session_timeout_ms = *session_timeout_ms,
                                    .assignment = {}};
    out.assignment.reserve(join.assignment.size());
    for (const consumer::TopicPartitions& tp : join.assignment) {
        out.assignment.push_back(
            protocol::TopicAssignment{.topic = tp.topic, .partitions = tp.partitions});
    }
    std::ranges::sort(out.assignment, {}, &protocol::TopicAssignment::topic);
    return out;
}

std::vector<broker::CommitEntry> to_broker(std::vector<protocol::CommitEntry> entries) {
    std::vector<broker::CommitEntry> out;
    out.reserve(entries.size());
    for (protocol::CommitEntry& e : entries) {
        out.push_back(broker::CommitEntry{.topic = std::move(e.topic),
                                          .partition = e.partition,
                                          .offset = e.offset,
                                          .metadata = std::move(e.metadata)});
    }
    return out;
}

std::vector<protocol::CommittedOffset> to_wire(std::vector<broker::CommittedEntry> entries) {
    std::vector<protocol::CommittedOffset> out;
    out.reserve(entries.size());
    for (broker::CommittedEntry& e : entries) {
        out.push_back(protocol::CommittedOffset{.topic = std::move(e.topic),
                                                .partition = e.partition,
                                                .offset = e.offset,
                                                .metadata = std::move(e.metadata)});
    }
    std::ranges::sort(out,
                      [](const protocol::CommittedOffset& a, const protocol::CommittedOffset& b) {
                          return std::tie(a.topic, a.partition) < std::tie(b.topic, b.partition);
                      });
    return out;
}

}  // namespace rivet::server
