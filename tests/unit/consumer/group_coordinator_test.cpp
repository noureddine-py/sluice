#include "consumer/group_coordinator.hpp"

#include <atomic>
#include <random>
#include <set>
#include <thread>

#include <gtest/gtest.h>

#include "support/manual_clock.hpp"

namespace rivet::consumer {
namespace {

using namespace std::chrono_literals;

class GroupCoordinatorTest : public ::testing::Test {
  protected:
    test::ManualClock clock_;
    std::map<std::string, std::uint32_t> topics_{{"orders", 6}, {"audit", 2}};
    int next_id_ = 0;
    GroupCoordinator coordinator_{
        clock_, 3, CoordinatorLimits{},
        [this](std::string_view t) -> std::optional<std::uint32_t> {
            const auto it = topics_.find(std::string(t));
            return it == topics_.end() ? std::nullopt : std::optional<std::uint32_t>(it->second);
        },
        [this] { return "m" + std::to_string(next_id_++); }};

    JoinResult join(const std::string& member = "", std::vector<std::string> topics = {"orders"},
                    std::chrono::milliseconds timeout = 10s) {
        auto r = coordinator_.join("g", member, topics, timeout);
        EXPECT_TRUE(r.ok()) << r.error().to_string();
        return r.ok() ? std::move(r).value() : JoinResult{};
    }

    static std::size_t partition_count(const JoinResult& r) {
        std::size_t n = 0;
        for (const auto& tp : r.assignment) {
            n += tp.partitions.size();
        }
        return n;
    }

    Status commit(const std::string& member, std::uint64_t generation,
                  std::vector<PartitionRef> parts, int* persisted = nullptr) {
        return coordinator_.commit("g", member, generation, parts, [&]() -> Status {
            if (persisted != nullptr) {
                ++*persisted;
            }
            return {};
        });
    }
};

TEST(Assignment, DealsPartitionsRoundRobinBySortedMember) {
    const Assignment a =
        assign_partitions({{"b", {"t"}}, {"a", {"t", "u"}}, {"c", {"u"}}}, {{"t", 5}, {"u", 2}});
    // t: subscribers a, b -> a gets 0,2,4; b gets 1,3. u: a, c -> a 0, c 1.
    ASSERT_EQ(a.at("a").size(), 2U);
    EXPECT_EQ(a.at("a")[0], (TopicPartitions{"t", {0, 2, 4}}));
    EXPECT_EQ(a.at("a")[1], (TopicPartitions{"u", {0}}));
    EXPECT_EQ(a.at("b"), (std::vector<TopicPartitions>{{"t", {1, 3}}}));
    EXPECT_EQ(a.at("c"), (std::vector<TopicPartitions>{{"u", {1}}}));
}

TEST(Assignment, MissingTopicsAndSurplusMembersGetNothing) {
    const Assignment a =
        assign_partitions({{"a", {"t", "gone"}}, {"b", {"t"}}, {"c", {"t"}}}, {{"t", 2}});
    EXPECT_EQ(a.at("a"), (std::vector<TopicPartitions>{{"t", {0}}}));
    EXPECT_EQ(a.at("b"), (std::vector<TopicPartitions>{{"t", {1}}}));
    EXPECT_TRUE(a.at("c").empty()) << "more members than partitions";
}

TEST_F(GroupCoordinatorTest, FirstMemberOwnsEveryPartition) {
    const JoinResult r = join();
    EXPECT_EQ(r.member_id, "m0");
    EXPECT_EQ(r.generation >> 32U, 3U) << "generation carries the incarnation";
    EXPECT_EQ(r.assignment, (std::vector<TopicPartitions>{{"orders", {0, 1, 2, 3, 4, 5}}}));
}

TEST_F(GroupCoordinatorTest, NewMemberStartsGenerationAndSplitsPartitions) {
    const JoinResult a = join();
    const JoinResult b = join();
    EXPECT_GT(b.generation, a.generation);
    EXPECT_EQ(partition_count(b), 3U);
    // The first member learns of the rebalance on its next heartbeat.
    EXPECT_EQ(coordinator_.heartbeat("g", a.member_id, a.generation).code(),
              ErrorCode::rebalance_required);
    const JoinResult a2 = join(a.member_id);
    EXPECT_EQ(a2.generation, b.generation) << "an unchanged rejoin does not start a generation";
    EXPECT_EQ(partition_count(a2), 3U);
    EXPECT_TRUE(coordinator_.heartbeat("g", a.member_id, a2.generation).ok());
}

TEST_F(GroupCoordinatorTest, SubscriptionChangeStartsGeneration) {
    const JoinResult a = join("", {"orders"});
    const JoinResult again = join(a.member_id, {"orders", "orders"});
    EXPECT_EQ(again.generation, a.generation) << "duplicates are normalised";
    const JoinResult changed = join(a.member_id, {"orders", "audit"});
    EXPECT_GT(changed.generation, a.generation);
    EXPECT_EQ(partition_count(changed), 8U);
}

TEST_F(GroupCoordinatorTest, JoinValidation) {
    EXPECT_EQ(coordinator_.join("g", "", std::vector<std::string>{"nope"}, 10s).code(),
              ErrorCode::unknown_topic);
    EXPECT_EQ(coordinator_.join("g", "", std::vector<std::string>{}, 10s).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(coordinator_.join("g", "", std::vector<std::string>{"orders"}, 10ms).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(coordinator_.join("g", "", std::vector<std::string>{"orders"}, 301s).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(coordinator_.join("g", "ghost", std::vector<std::string>{"orders"}, 10s).code(),
              ErrorCode::unknown_member);
}

TEST_F(GroupCoordinatorTest, CommitFencingChecks) {
    const JoinResult a = join();
    int persisted = 0;
    EXPECT_TRUE(commit(a.member_id, a.generation, {{"orders", 0}, {"orders", 5}}, &persisted).ok());
    EXPECT_EQ(persisted, 1);

    const JoinResult b = join();
    // a still holds the old generation.
    EXPECT_EQ(commit(a.member_id, a.generation, {{"orders", 0}}, &persisted).code(),
              ErrorCode::rebalance_required);
    // b may commit only what it owns now.
    const auto& owned = b.assignment.front().partitions;
    const std::uint32_t mine = owned.front();
    const std::uint32_t theirs = mine == 0 ? 1 : 0;
    EXPECT_TRUE(commit(b.member_id, b.generation, {{"orders", mine}}, &persisted).ok());
    EXPECT_EQ(commit(b.member_id, b.generation, {{"orders", theirs}}, &persisted).code(),
              ErrorCode::fenced);
    EXPECT_EQ(commit(b.member_id, b.generation, {{"audit", 0}}, &persisted).code(),
              ErrorCode::fenced)
        << "partition of a topic the member does not subscribe to";
    EXPECT_EQ(commit("ghost", b.generation, {{"orders", mine}}, &persisted).code(),
              ErrorCode::unknown_member);
    EXPECT_EQ(commit(b.member_id, b.generation + 1, {{"orders", mine}}, &persisted).code(),
              ErrorCode::fenced)
        << "a generation never issued";
    EXPECT_EQ(commit(b.member_id, (2ULL << 32U) | 99, {{"orders", mine}}, &persisted).code(),
              ErrorCode::fenced)
        << "a generation from an earlier incarnation";
    EXPECT_EQ(persisted, 2) << "rejected commits never reach the persist step";
}

TEST_F(GroupCoordinatorTest, PersistFailureIsReturnedAndLeaseNotRenewed) {
    const JoinResult a = join("", {"orders"}, 2s);
    clock_.advance(1500ms);
    const Status s = coordinator_.commit("g", a.member_id, a.generation,
                                         std::vector<PartitionRef>{{"orders", 1}},
                                         [] { return Status(Error(ErrorCode::unavailable, "x")); });
    EXPECT_EQ(s.code(), ErrorCode::unavailable);
    clock_.advance(600ms);
    EXPECT_EQ(coordinator_.expire_sessions(), 1U) << "the failed commit did not renew the lease";
}

TEST_F(GroupCoordinatorTest, LeaseExpiryRemovesMemberAndReassigns) {
    const JoinResult a = join("", {"orders"}, 2s);
    const JoinResult b = join("", {"orders"}, 5s);
    clock_.advance(1500ms);
    ASSERT_TRUE(coordinator_.heartbeat("g", b.member_id, b.generation).ok());
    clock_.advance(1s);  // a's lease (2s) expired; b's was renewed
    EXPECT_EQ(coordinator_.expire_sessions(), 1U);
    EXPECT_EQ(coordinator_.heartbeat("g", a.member_id, b.generation).code(),
              ErrorCode::unknown_member);
    EXPECT_EQ(coordinator_.heartbeat("g", b.member_id, b.generation).code(),
              ErrorCode::rebalance_required);
    const JoinResult b2 = join(b.member_id, {"orders"}, 5s);
    EXPECT_EQ(partition_count(b2), 6U) << "the survivor takes over every partition";
}

TEST_F(GroupCoordinatorTest, ExpiredMemberIsRejectedEvenWithoutSweep) {
    const JoinResult a = join("", {"orders"}, 1s);
    clock_.advance(1001ms);
    EXPECT_EQ(commit(a.member_id, a.generation, {{"orders", 0}}).code(), ErrorCode::unknown_member)
        << "expiry is checked on every operation, not only by the sweep";
}

TEST_F(GroupCoordinatorTest, LeaveReassignsImmediately) {
    const JoinResult a = join();
    const JoinResult b = join();
    ASSERT_TRUE(coordinator_.leave("g", a.member_id).ok());
    EXPECT_EQ(coordinator_.leave("g", a.member_id).code(), ErrorCode::unknown_member);
    const JoinResult b2 = join(b.member_id);
    EXPECT_GT(b2.generation, b.generation);
    EXPECT_EQ(partition_count(b2), 6U);
}

TEST_F(GroupCoordinatorTest, ManualCommitOnlyWhileGroupIsEmpty) {
    int persisted = 0;
    EXPECT_TRUE(commit("", 0, {{"orders", 0}}, &persisted).ok()) << "group does not exist yet";
    const JoinResult a = join();
    EXPECT_EQ(commit("", 0, {{"orders", 0}}, &persisted).code(), ErrorCode::fenced);
    ASSERT_TRUE(coordinator_.leave("g", a.member_id).ok());
    EXPECT_TRUE(commit("", 0, {{"orders", 0}}, &persisted).ok());
    EXPECT_EQ(persisted, 2);
}

TEST_F(GroupCoordinatorTest, GenerationsAreMonotonicAcrossIncarnationsAndGroups) {
    const JoinResult before = join();
    GroupCoordinator restarted(clock_, 4, CoordinatorLimits{},
                               [](std::string_view) { return std::optional<std::uint32_t>(1); });
    const auto after = restarted.join("g", "", std::vector<std::string>{"orders"}, 10s);
    ASSERT_TRUE(after.ok());
    EXPECT_GT(after->generation, before.generation);
    EXPECT_EQ(after->member_id.size(), 32U) << "default ids are 128 random bits in hex";
    EXPECT_EQ(restarted.heartbeat("g", before.member_id, before.generation).code(),
              ErrorCode::unknown_member)
        << "members do not survive a restart";

    // A group that empties and is retired never reuses a generation.
    ASSERT_TRUE(coordinator_.leave("g", before.member_id).ok());
    EXPECT_EQ(coordinator_.expire_sessions(), 0U);
    EXPECT_TRUE(coordinator_.list_groups().empty()) << "empty groups are retired";
    EXPECT_GT(join().generation, before.generation);
}

TEST_F(GroupCoordinatorTest, TopicDeletionStartsGenerationForSubscribers) {
    const JoinResult a = join("", {"orders", "audit"});
    join("", {"audit"});
    const auto g1 = coordinator_.describe("g")->generation;
    topics_.erase("orders");
    coordinator_.on_topic_deleted("orders");
    const auto g2 = coordinator_.describe("g")->generation;
    EXPECT_GT(g2, g1);
    EXPECT_EQ(commit(a.member_id, g2, {{"orders", 0}}).code(), ErrorCode::fenced);
}

TEST_F(GroupCoordinatorTest, LimitsAreEnforced) {
    CoordinatorLimits limits;
    limits.max_members_per_group = 2;
    limits.max_groups = 1;
    GroupCoordinator small(clock_, 1, limits,
                           [](std::string_view) { return std::optional<std::uint32_t>(4); });
    const std::vector<std::string> t{"x"};
    ASSERT_TRUE(small.join("g", "", t, 10s).ok());
    ASSERT_TRUE(small.join("g", "", t, 10s).ok());
    EXPECT_EQ(small.join("g", "", t, 10s).code(), ErrorCode::resource_exhausted);
    EXPECT_EQ(small.join("other", "", t, 10s).code(), ErrorCode::resource_exhausted);
}

TEST_F(GroupCoordinatorTest, DescribeReportsMembersAndLeases) {
    const JoinResult a = join("", {"orders"}, 10s);
    clock_.advance(4s);
    const auto d = coordinator_.describe("g");
    ASSERT_TRUE(d.has_value());
    EXPECT_EQ(d->generation, a.generation);
    ASSERT_EQ(d->members.size(), 1U);
    EXPECT_EQ(d->members[0].lease_remaining, 6s);
    EXPECT_EQ(coordinator_.member_count(), 1U);
    EXPECT_FALSE(coordinator_.describe("missing").has_value());
}

// Concurrent joins, heartbeats, commits and leaves. Invariant checked at the
// end of every commit: the persist step only ever runs for a member that owns
// the partition in the current generation, i.e. no two members ever commit the
// same partition within one generation.
TEST(GroupCoordinatorConcurrency, CommitsAreFencedUnderChurn) {
    test::ManualClock clock;
    GroupCoordinator c(clock, 1, CoordinatorLimits{},
                       [](std::string_view) { return std::optional<std::uint32_t>(8); });
    std::mutex seen_mu;
    std::map<std::pair<std::uint64_t, std::uint32_t>, std::string> committer;  // (gen, p) -> member
    std::atomic<bool> violation{false};
    std::atomic<int> accepted{0};

    const unsigned seed = 20261115;
    std::vector<std::thread> threads;
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(seed + static_cast<unsigned>(t));
            const std::vector<std::string> topics{"t"};
            for (int round = 0; round < 40; ++round) {
                auto joined = c.join("g", "", topics, 30s);
                if (!joined.ok()) {
                    continue;
                }
                for (int i = 0; i < 20; ++i) {
                    const auto p = static_cast<std::uint32_t>(rng() % 8);
                    const std::vector<PartitionRef> parts{{"t", p}};
                    const std::uint64_t gen = joined->generation;
                    const Status s = c.commit("g", joined->member_id, gen, parts, [&]() -> Status {
                        const std::scoped_lock lock(seen_mu);
                        auto [it, inserted] =
                            committer.emplace(std::pair{gen, p}, joined->member_id);
                        if (!inserted && it->second != joined->member_id) {
                            violation = true;
                        }
                        return {};
                    });
                    if (s.ok()) {
                        ++accepted;
                    } else if (s.code() == ErrorCode::rebalance_required) {
                        auto again = c.join("g", joined->member_id, topics, 30s);
                        if (again.ok()) {
                            joined = std::move(again);
                        }
                    }
                }
                (void)c.leave("g", joined->member_id);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    EXPECT_FALSE(violation.load());
    EXPECT_GT(accepted.load(), 0) << "seed " << seed;
}

}  // namespace
}  // namespace rivet::consumer
