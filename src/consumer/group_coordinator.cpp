#include "consumer/group_coordinator.hpp"

#include <algorithm>
#include <format>
#include <random>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet::consumer {
namespace {

std::string random_member_id() {
    std::random_device rd;
    std::string out;
    out.reserve(32);
    for (int i = 0; i < 4; ++i) {
        out += std::format("{:08x}", rd());
    }
    return out;
}

std::vector<std::string> normalise_topics(std::span<const std::string> topics) {
    std::vector<std::string> out(topics.begin(), topics.end());
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
}

Error unknown_member(std::string_view group, std::string_view member) {
    return make_error(ErrorCode::unknown_member, "member '{}' is not in group '{}'", member, group);
}

}  // namespace

GroupCoordinator::GroupCoordinator(const Clock& clock, std::uint64_t incarnation,
                                   CoordinatorLimits limits, PartitionCountLookup partition_counts,
                                   MemberIdGenerator member_ids)
    : clock_(&clock),
      incarnation_(incarnation),
      limits_(limits),
      partition_counts_(std::move(partition_counts)),
      member_ids_(member_ids ? std::move(member_ids) : MemberIdGenerator(random_member_id)) {
    RIVET_ASSERT(incarnation_ > 0 && incarnation_ <= 0xFFFFFFFFULL,
                 "incarnation must fit the high half of a generation");
}

GroupCoordinator::LockedGroup GroupCoordinator::lock_group(std::string_view name, bool create,
                                                           bool* exhausted) {
    for (;;) {
        std::shared_ptr<Group> group;
        {
            const std::scoped_lock lock(mu_);
            const auto it = groups_.find(name);
            if (it != groups_.end()) {
                group = it->second;
            } else if (create) {
                if (groups_.size() >= limits_.max_groups) {
                    if (exhausted != nullptr) {
                        *exhausted = true;
                    }
                    return {};
                }
                group = std::make_shared<Group>();
                groups_.emplace(std::string(name), group);
            } else {
                return {};
            }
        }
        std::unique_lock group_lock(group->mu);
        if (!group->retired) {
            return LockedGroup{std::move(group), std::move(group_lock)};
        }
        // Retired between the lookup and the lock; look it up again.
    }
}

void GroupCoordinator::renew(Member& member) const {
    member.lease_expiry = clock_->now() + member.session_timeout;
}

void GroupCoordinator::start_generation(Group& group) {
    std::uint32_t counter = 0;
    {
        const std::scoped_lock lock(mu_);
        RIVET_ASSERT(next_counter_ != 0, "generation counter exhausted in this incarnation");
        counter = next_counter_++;
    }
    group.generation = (incarnation_ << 32U) | counter;

    Subscriptions subscriptions;
    PartitionCounts counts;
    for (const auto& [id, member] : group.members) {
        subscriptions[id] = member.topics;
        for (const std::string& topic : member.topics) {
            if (!counts.contains(topic)) {
                if (const auto n = partition_counts_(topic)) {
                    counts[topic] = *n;
                }
            }
        }
    }
    group.assignment = assign_partitions(subscriptions, counts);
    group.owners.clear();
    for (const auto& [member, topics] : group.assignment) {
        for (const TopicPartitions& tp : topics) {
            for (const std::uint32_t p : tp.partitions) {
                group.owners[{tp.topic, p}] = member;
            }
        }
    }
}

std::size_t GroupCoordinator::expire_locked(Group& group, MonoTime now) {
    const std::size_t removed =
        std::erase_if(group.members, [&](const auto& kv) { return kv.second.lease_expiry <= now; });
    if (removed > 0) {
        start_generation(group);
    }
    return removed;
}

Status GroupCoordinator::check_generation(const Group& group, std::uint64_t generation) const {
    if (generation == group.generation) {
        return {};
    }
    if ((generation >> 32U) == incarnation_ && generation < group.generation) {
        return make_error(ErrorCode::rebalance_required,
                          "generation {} is older than the current generation {}; rejoin",
                          generation, group.generation);
    }
    return make_error(ErrorCode::fenced, "generation {} was not issued to this group", generation);
}

Result<JoinResult> GroupCoordinator::join(std::string_view group_name, std::string_view member_id,
                                          std::span<const std::string> topics,
                                          std::chrono::milliseconds session_timeout) {
    if (session_timeout < limits_.min_session_timeout
        || session_timeout > limits_.max_session_timeout) {
        return make_error(ErrorCode::invalid_argument,
                          "session timeout {} ms is outside [{}, {}] ms", session_timeout.count(),
                          limits_.min_session_timeout.count(), limits_.max_session_timeout.count());
    }
    std::vector<std::string> subscription = normalise_topics(topics);
    if (subscription.empty() || subscription.size() > limits_.max_topics_per_subscription) {
        return make_error(ErrorCode::invalid_argument, "a member must subscribe to 1 to {} topics",
                          limits_.max_topics_per_subscription);
    }
    for (const std::string& topic : subscription) {
        if (!partition_counts_(topic)) {
            return make_error(ErrorCode::unknown_topic, "topic '{}' does not exist", topic);
        }
    }

    bool exhausted = false;
    LockedGroup locked = lock_group(group_name, /*create=*/member_id.empty(), &exhausted);
    if (exhausted) {
        return make_error(ErrorCode::resource_exhausted, "too many consumer groups (limit {})",
                          limits_.max_groups);
    }
    if (!locked.group) {
        return unknown_member(group_name, member_id);
    }
    Group& group = *locked.group;
    expire_locked(group, clock_->now());

    std::string id(member_id);
    if (id.empty()) {
        if (group.members.size() >= limits_.max_members_per_group) {
            return make_error(ErrorCode::resource_exhausted,
                              "group '{}' already has {} members (limit)", group_name,
                              group.members.size());
        }
        do {
            id = member_ids_();
        } while (group.members.contains(id));
        Member& m = group.members[id];
        m.topics = std::move(subscription);
        m.session_timeout = session_timeout;
        renew(m);
        start_generation(group);
    } else {
        const auto it = group.members.find(id);
        if (it == group.members.end()) {
            return unknown_member(group_name, member_id);
        }
        Member& m = it->second;
        m.session_timeout = session_timeout;
        renew(m);
        if (m.topics != subscription) {
            m.topics = std::move(subscription);
            start_generation(group);
        }
    }

    JoinResult out;
    out.member_id = id;
    out.generation = group.generation;
    out.session_timeout = session_timeout;
    out.assignment = group.assignment[id];
    return out;
}

Status GroupCoordinator::heartbeat(std::string_view group_name, std::string_view member_id,
                                   std::uint64_t generation) {
    LockedGroup locked = lock_group(group_name, false, nullptr);
    if (!locked.group) {
        return unknown_member(group_name, member_id);
    }
    Group& group = *locked.group;
    expire_locked(group, clock_->now());
    const auto it = group.members.find(std::string(member_id));
    if (it == group.members.end()) {
        return unknown_member(group_name, member_id);
    }
    // The lease is renewed even when the generation is stale: the member is
    // alive and about to rejoin, and expiring it would cause another rebalance.
    renew(it->second);
    return check_generation(group, generation);
}

Status GroupCoordinator::leave(std::string_view group_name, std::string_view member_id) {
    LockedGroup locked = lock_group(group_name, false, nullptr);
    if (!locked.group) {
        return unknown_member(group_name, member_id);
    }
    Group& group = *locked.group;
    if (group.members.erase(std::string(member_id)) == 0) {
        return unknown_member(group_name, member_id);
    }
    start_generation(group);
    return {};
}

Status GroupCoordinator::commit(std::string_view group_name, std::string_view member_id,
                                std::uint64_t generation, std::span<const PartitionRef> partitions,
                                const PersistCommit& persist) {
    const bool manual = member_id.empty() && generation == 0;
    LockedGroup locked = lock_group(group_name, false, nullptr);
    if (!locked.group) {
        if (manual) {
            return persist();
        }
        return unknown_member(group_name, member_id);
    }
    Group& group = *locked.group;
    expire_locked(group, clock_->now());

    if (manual) {
        if (!group.members.empty()) {
            return make_error(ErrorCode::fenced,
                              "group '{}' has {} active members; manual commits require an "
                              "empty group",
                              group_name, group.members.size());
        }
        return persist();
    }

    const auto member = group.members.find(std::string(member_id));
    if (member == group.members.end()) {
        return unknown_member(group_name, member_id);
    }
    RIVET_TRY(check_generation(group, generation));
    for (const PartitionRef& ref : partitions) {
        const auto owner = group.owners.find({ref.topic, ref.partition});
        if (owner == group.owners.end() || owner->second != member->first) {
            return make_error(ErrorCode::fenced,
                              "partition {}/{} is not assigned to member '{}' in generation {}",
                              ref.topic, ref.partition, member_id, generation);
        }
    }
    RIVET_TRY(persist());
    renew(member->second);
    return {};
}

std::size_t GroupCoordinator::expire_sessions() {
    std::vector<std::shared_ptr<Group>> groups;
    {
        const std::scoped_lock lock(mu_);
        groups.reserve(groups_.size());
        for (const auto& [name, group] : groups_) {
            groups.push_back(group);
        }
    }
    const MonoTime now = clock_->now();
    std::size_t removed = 0;
    for (const auto& group : groups) {
        const std::scoped_lock lock(group->mu);
        removed += expire_locked(*group, now);
    }

    // Retire empty groups. try_lock keeps the map lock from waiting behind a
    // group that is in the middle of a durable commit.
    const std::scoped_lock lock(mu_);
    for (auto it = groups_.begin(); it != groups_.end();) {
        std::unique_lock group_lock(it->second->mu, std::try_to_lock);
        if (group_lock.owns_lock() && it->second->members.empty()) {
            it->second->retired = true;
            it = groups_.erase(it);
        } else {
            ++it;
        }
    }
    return removed;
}

void GroupCoordinator::on_topic_deleted(std::string_view topic) {
    rebalance_subscribers(topic);
}

void GroupCoordinator::on_topic_partitions_changed(std::string_view topic) {
    rebalance_subscribers(topic);
}

void GroupCoordinator::rebalance_subscribers(std::string_view topic) {
    std::vector<std::shared_ptr<Group>> groups;
    {
        const std::scoped_lock lock(mu_);
        for (const auto& [name, group] : groups_) {
            groups.push_back(group);
        }
    }
    for (const auto& group : groups) {
        const std::scoped_lock lock(group->mu);
        const bool subscribed =
            std::any_of(group->members.begin(), group->members.end(), [&](const auto& kv) {
                return std::binary_search(kv.second.topics.begin(), kv.second.topics.end(), topic);
            });
        if (subscribed) {
            start_generation(*group);
        }
    }
}

std::optional<GroupDescription> GroupCoordinator::describe(std::string_view group_name) const {
    std::shared_ptr<Group> group;
    {
        const std::scoped_lock lock(mu_);
        const auto it = groups_.find(group_name);
        if (it == groups_.end()) {
            return std::nullopt;
        }
        group = it->second;
    }
    const std::scoped_lock lock(group->mu);
    GroupDescription out;
    out.group = std::string(group_name);
    out.generation = group->generation;
    const MonoTime now = clock_->now();
    for (const auto& [id, member] : group->members) {
        MemberDescription d;
        d.member_id = id;
        d.topics = member.topics;
        if (const auto a = group->assignment.find(id); a != group->assignment.end()) {
            d.assignment = a->second;
        }
        d.lease_remaining = std::max(
            std::chrono::milliseconds::zero(),
            std::chrono::duration_cast<std::chrono::milliseconds>(member.lease_expiry - now));
        out.members.push_back(std::move(d));
    }
    return out;
}

std::vector<std::string> GroupCoordinator::list_groups() const {
    const std::scoped_lock lock(mu_);
    std::vector<std::string> out;
    out.reserve(groups_.size());
    for (const auto& [name, group] : groups_) {
        out.push_back(name);
    }
    return out;
}

std::size_t GroupCoordinator::member_count() const {
    std::vector<std::shared_ptr<Group>> groups;
    {
        const std::scoped_lock lock(mu_);
        for (const auto& [name, group] : groups_) {
            groups.push_back(group);
        }
    }
    std::size_t n = 0;
    for (const auto& group : groups) {
        const std::scoped_lock lock(group->mu);
        n += group->members.size();
    }
    return n;
}

}  // namespace rivet::consumer
