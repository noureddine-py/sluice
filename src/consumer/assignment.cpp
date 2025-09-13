#include "consumer/assignment.hpp"

#include <algorithm>
#include <set>

namespace rivet::consumer {

Assignment assign_partitions(const Subscriptions& subscriptions,
                             const PartitionCounts& partition_counts) {
    // topic -> sorted subscribers. std::map/std::set give the deterministic
    // order the contract requires.
    std::map<std::string, std::set<std::string>> subscribers;
    Assignment out;
    for (const auto& [member, topics] : subscriptions) {
        out[member];
        for (const std::string& topic : topics) {
            subscribers[topic].insert(member);
        }
    }
    for (const auto& [topic, members] : subscribers) {
        const auto count = partition_counts.find(topic);
        if (count == partition_counts.end() || members.empty()) {
            continue;
        }
        const std::vector<std::string> ordered(members.begin(), members.end());
        std::map<std::string, std::vector<std::uint32_t>> dealt;
        for (std::uint32_t p = 0; p < count->second; ++p) {
            dealt[ordered[p % ordered.size()]].push_back(p);
        }
        for (auto& [member, partitions] : dealt) {
            out[member].push_back(TopicPartitions{topic, std::move(partitions)});
        }
    }
    return out;
}

}  // namespace rivet::consumer
