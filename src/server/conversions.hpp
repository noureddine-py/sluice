#pragma once

// Explicit mapping between the wire types of src/protocol and the broker's
// domain types. Enumerations never convert by numeric value: the wire numbers
// its enums from 1 and the storage enums from 0.
//
// Inputs that came off the wire have already passed their decode()
// validation, so enum arguments are always in range.

#include <cstdint>
#include <vector>

#include <rivet/error.hpp>

#include "broker/broker.hpp"
#include "catalog/topic.hpp"
#include "consumer/group_coordinator.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/partition_messages.hpp"
#include "protocol/topic_messages.hpp"
#include "storage/partition_log.hpp"

namespace rivet::server {

[[nodiscard]] storage::Durability to_storage(protocol::Durability durability) noexcept;
[[nodiscard]] protocol::Durability to_wire(storage::Durability durability) noexcept;
[[nodiscard]] protocol::PartitionState to_wire(storage::PartitionState state) noexcept;
[[nodiscard]] protocol::AckLevel to_wire(broker::AckLevel level) noexcept;
[[nodiscard]] broker::OffsetQuery to_broker(protocol::OffsetQuery query) noexcept;

// The configuration of a new topic: `defaults` with every present override
// applied. Value ranges are left to catalog::TopicConfig::validate().
[[nodiscard]] catalog::TopicConfig to_catalog(const protocol::TopicConfigOverrides& overrides,
                                              const catalog::TopicConfig& defaults);

// internal if a stored value cannot be represented on the wire.
[[nodiscard]] Result<protocol::TopicConfig> to_wire(const catalog::TopicConfig& config);
[[nodiscard]] Result<protocol::TopicDescription> to_wire(
    const broker::TopicDescription& description);
[[nodiscard]] Result<protocol::JoinGroupResponse> to_wire(const consumer::JoinResult& join);

[[nodiscard]] std::vector<broker::CommitEntry> to_broker(
    std::vector<protocol::CommitEntry> entries);

// Sorted by (topic, partition), as the wire requires of the set.
[[nodiscard]] std::vector<protocol::CommittedOffset> to_wire(
    std::vector<broker::CommittedEntry> entries);

}  // namespace rivet::server
