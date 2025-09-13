#pragma once

// Deterministic partition assignment (docs/contracts/consumer-groups.md §3).

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace rivet::consumer {

struct TopicPartitions {
    std::string topic;
    std::vector<std::uint32_t> partitions;  // ascending

    friend bool operator==(const TopicPartitions&, const TopicPartitions&) = default;
};

// member id -> subscribed topics (any order, duplicates ignored).
using Subscriptions = std::map<std::string, std::vector<std::string>>;
// topic -> partition count; topics absent from the map get no assignment.
using PartitionCounts = std::map<std::string, std::uint32_t>;
// member id -> assignment, topics in name order. Every member of
// `subscriptions` appears, possibly with an empty assignment.
using Assignment = std::map<std::string, std::vector<TopicPartitions>>;

// For each topic, sorts its subscribers by member id and deals partitions
// round-robin in partition order, so each partition has exactly one owner and
// counts per member differ by at most one per topic.
[[nodiscard]] Assignment assign_partitions(const Subscriptions& subscriptions,
                                           const PartitionCounts& partition_counts);

}  // namespace rivet::consumer
