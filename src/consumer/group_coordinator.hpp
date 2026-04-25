#pragma once

// Consumer-group membership, leases, generations and commit fencing
// (docs/contracts/consumer-groups.md). The coordinator keeps groups in memory
// only; committed positions are persisted by the caller-supplied persist step
// of commit(), normally the catalog.
//
// Thread-safe. `mu_` guards the group map and is held only briefly. Each group
// has its own mutex, held for the whole of an operation on that group,
// including the persist step of commit(): a rebalance can therefore never
// interleave between the fencing checks and the durable write of a commit.
// Lock order: mu_ before any group mutex; never two group mutexes at once.

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "consumer/assignment.hpp"

namespace rivet::consumer {

struct CoordinatorLimits {
    std::chrono::milliseconds min_session_timeout{1'000};
    std::chrono::milliseconds max_session_timeout{300'000};
    std::size_t max_members_per_group = 1'000;
    std::size_t max_topics_per_subscription = 100;
    std::size_t max_groups = 10'000;
};

struct JoinResult {
    std::string member_id;
    std::uint64_t generation = 0;
    std::chrono::milliseconds session_timeout{};
    std::vector<TopicPartitions> assignment;
};

struct PartitionRef {
    std::string topic;
    std::uint32_t partition = 0;
};

struct MemberDescription {
    std::string member_id;
    std::vector<std::string> topics;
    std::vector<TopicPartitions> assignment;
    std::chrono::milliseconds lease_remaining{};
};

struct GroupDescription {
    std::string group;
    std::uint64_t generation = 0;
    std::vector<MemberDescription> members;
};

class GroupCoordinator {
  public:
    // Partition count of an existing topic, nullopt if it does not exist.
    using PartitionCountLookup = std::function<std::optional<std::uint32_t>(std::string_view)>;
    using MemberIdGenerator = std::function<std::string()>;

    // `incarnation` forms the high half of every generation. The default
    // member id generator draws 128 bits from std::random_device.
    GroupCoordinator(const Clock& clock, std::uint64_t incarnation, CoordinatorLimits limits,
                     PartitionCountLookup partition_counts, MemberIdGenerator member_ids = {});

    GroupCoordinator(const GroupCoordinator&) = delete;
    GroupCoordinator& operator=(const GroupCoordinator&) = delete;
    ~GroupCoordinator() = default;

    // Joins or rejoins. An empty member_id creates a member; a non-empty one
    // must name a current member (else unknown_member). A new generation starts
    // only if membership or the member's subscription changed.
    [[nodiscard]] Result<JoinResult> join(std::string_view group, std::string_view member_id,
                                          std::span<const std::string> topics,
                                          std::chrono::milliseconds session_timeout);

    // Renews the lease. unknown_member, rebalance_required (older generation)
    // or fenced (a generation this group never issued).
    [[nodiscard]] Status heartbeat(std::string_view group, std::string_view member_id,
                                   std::uint64_t generation);

    [[nodiscard]] Status leave(std::string_view group, std::string_view member_id);

    // The step that makes a commit durable. Runs with the group locked, after
    // every fencing check has passed. Its error is returned unchanged.
    using PersistCommit = std::function<Status()>;

    // Applies checks 1-4 of consumer-groups.md §4 (offset ranges, check 5, are
    // the caller's, done inside `persist` or before calling), then runs
    // `persist` with the group still locked and renews the lease if it
    // succeeds. An empty member_id with generation 0 is a manual commit,
    // allowed only while the group has no members.
    [[nodiscard]] Status commit(std::string_view group, std::string_view member_id,
                                std::uint64_t generation, std::span<const PartitionRef> partitions,
                                const PersistCommit& persist);

    // Removes members whose lease has expired, starting new generations where
    // membership changed. Returns the number of members removed.
    std::size_t expire_sessions();

    // Starts a new generation for every group subscribed to `topic`, whose
    // partitions no longer exist.
    void on_topic_deleted(std::string_view topic);
    // Starts a new generation for every group subscribed to `topic`, which
    // has gained partitions: the new assignment includes them. Call it once
    // the partition count lookup reports the new count.
    void on_topic_partitions_changed(std::string_view topic);

    [[nodiscard]] std::optional<GroupDescription> describe(std::string_view group) const;
    [[nodiscard]] std::vector<std::string> list_groups() const;
    [[nodiscard]] std::size_t member_count() const;

    [[nodiscard]] std::uint64_t incarnation() const noexcept { return incarnation_; }

  private:
    struct Member {
        std::vector<std::string> topics;  // sorted, unique
        std::chrono::milliseconds session_timeout{};
        MonoTime lease_expiry{};
    };

    struct Group {
        std::mutex mu;
        // Set (with both mu_ and this mutex held) when the group is removed from
        // groups_; an operation that finds it set looks the group up again.
        bool retired = false;
        std::map<std::string, Member> members;
        std::uint64_t generation = 0;
        Assignment assignment;
        // (topic, partition) -> owner in the current generation.
        std::map<std::pair<std::string, std::uint32_t>, std::string> owners;
    };

    // Require the group's mutex.
    void start_generation(Group& group);
    // A new generation for every group with a member subscribed to `topic`.
    void rebalance_subscribers(std::string_view topic);
    std::size_t expire_locked(Group& group, MonoTime now);
    [[nodiscard]] Status check_generation(const Group& group, std::uint64_t generation) const;
    void renew(Member& member) const;

    // Returns the group locked, creating it if `create` is set. nullptr (and no
    // lock) if it does not exist and `create` is false, or if creating it
    // would exceed max_groups (then `exhausted` is set).
    struct LockedGroup {
        std::shared_ptr<Group> group;
        std::unique_lock<std::mutex> lock;
    };
    [[nodiscard]] LockedGroup lock_group(std::string_view name, bool create, bool* exhausted);

    const Clock* clock_;
    const std::uint64_t incarnation_;
    const CoordinatorLimits limits_;
    PartitionCountLookup partition_counts_;
    MemberIdGenerator member_ids_;

    // Generations are drawn from one counter for all groups, so a group that is
    // removed and recreated still never reuses a generation in an incarnation.
    std::uint32_t next_counter_ = 1;  // guarded by mu_

    mutable std::mutex mu_;
    // shared_ptr so an operation can keep a group alive after releasing mu_
    // while a concurrent leave or expiry empties it.
    std::map<std::string, std::shared_ptr<Group>, std::less<>> groups_;
};

}  // namespace rivet::consumer
