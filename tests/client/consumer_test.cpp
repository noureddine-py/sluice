// rivet::Consumer against a real server: delivery order, reset policies,
// two members sharing a group through rebalances, commits that survive a
// server restart (acceptance scenario 7), fencing, heartbeats and leaving.

#include <chrono>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/consumer.hpp>

#include "client/support/client_fixture.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;

using Clock = std::chrono::steady_clock;

class ConsumerTest : public ClientFixture {
  protected:
    [[nodiscard]] static ConsumerOptions group_options(const std::string& group,
                                                       const std::string& topic) {
        return ConsumerOptions{.group = group,
                               .topics = {topic},
                               .session_timeout = seconds(10),
                               .heartbeat_interval = milliseconds(100),
                               .fetch_max_wait = milliseconds(100)};
    }

    [[nodiscard]] Consumer make_consumer(const ConsumerOptions& o) const {
        Result<Consumer> consumer = Consumer::create(options(), o);
        EXPECT_TRUE(consumer.ok()) << consumer.error().to_string();
        return std::move(consumer).value();
    }

    void publish(Client& client, const std::string& topic, std::uint32_t partition, int count,
                 const std::string& prefix) {
        std::vector<Record> batch;
        for (int i = 0; i < count; ++i) {
            batch.push_back(Record{.key = std::nullopt,
                                   .value = prefix + std::to_string(i),
                                   .headers = {},
                                   .timestamp_ms = {}});
        }
        const Result<PublishResult> published = client.publish(topic, partition, batch);
        ASSERT_TRUE(published.ok()) << published.error().to_string();
    }

    // Polls until `want` messages have arrived or `timeout` passes.
    [[nodiscard]] static std::vector<Message> poll_for(Consumer& consumer, std::size_t want,
                                                       std::chrono::milliseconds timeout) {
        std::vector<Message> out;
        const auto deadline = Clock::now() + timeout;
        while (out.size() < want && Clock::now() < deadline) {
            Result<std::vector<Message>> batch = consumer.poll(milliseconds(100));
            EXPECT_TRUE(batch.ok()) << batch.error().to_string();
            if (!batch.ok()) {
                break;
            }
            for (Message& m : *batch) {
                out.push_back(std::move(m));
            }
        }
        return out;
    }

    // Polls until `condition` holds; false if `timeout` passes first.
    [[nodiscard]] static bool poll_until(Consumer& consumer, const std::function<bool()>& condition,
                                         std::chrono::milliseconds timeout) {
        const auto deadline = Clock::now() + timeout;
        while (!condition()) {
            if (Clock::now() >= deadline) {
                return false;
            }
            (void)consumer.poll(milliseconds(50));
        }
        return true;
    }
};

// Records each member's assignment per generation and fails if a partition
// ever has two owners in one generation.
class OwnershipLog {
  public:
    void observe(const Consumer& consumer) {
        const std::uint64_t generation = consumer.generation();
        const std::string member = consumer.member_id();
        for (const TopicPartition& tp : consumer.assignment()) {
            const auto [it, inserted] = owners_[generation].emplace(tp.partition, member);
            EXPECT_TRUE(inserted || it->second == member)
                << "partition " << tp.partition << " owned by two members in generation "
                << generation;
        }
    }

  private:
    std::map<std::uint64_t, std::map<std::uint32_t, std::string>> owners_;
};

TEST_F(ConsumerTest, ConsumesFromTheEarliestOffsetInOrderAndCommits) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("orders", 2).ok());
    publish(admin, "orders", 0, 30, "a");
    publish(admin, "orders", 1, 30, "b");

    Consumer consumer = make_consumer(group_options("billing", "orders"));
    EXPECT_NE(consumer.generation(), 0U);
    EXPECT_FALSE(consumer.member_id().empty());
    ASSERT_EQ(consumer.assignment().size(), 2U);
    const std::vector<Message> messages = poll_for(consumer, 60, seconds(10));
    ASSERT_EQ(messages.size(), 60U);
    std::map<std::uint32_t, std::uint64_t> next;
    for (const Message& m : messages) {
        EXPECT_EQ(m.offset, next[m.partition]) << "partition " << m.partition;
        EXPECT_EQ(m.value, (m.partition == 0 ? "a" : "b") + std::to_string(m.offset));
        next[m.partition] = m.offset + 1;
    }
    const TopicPartition p0{.topic = "orders", .partition = 0};
    EXPECT_EQ(consumer.position(p0), std::optional<std::uint64_t>(30));
    ASSERT_TRUE(consumer.commit().ok());
    const Result<std::vector<CommittedOffset>> committed =
        admin.fetch_committed_offsets("billing", {});
    ASSERT_TRUE(committed.ok()) << committed.error().to_string();
    ASSERT_EQ(committed->size(), 2U);
    for (const CommittedOffset& c : *committed) {
        EXPECT_EQ(c.offset, std::optional<std::uint64_t>(30));  // the next offset to read
    }
    ASSERT_TRUE(consumer.close().ok());
    EXPECT_EQ(consumer.poll(milliseconds(10)).code(), ErrorCode::cancelled);

    // A later member of the group continues from the committed positions.
    Consumer successor = make_consumer(group_options("billing", "orders"));
    publish(admin, "orders", 0, 1, "late");
    const std::vector<Message> rest = poll_for(successor, 1, seconds(10));
    ASSERT_EQ(rest.size(), 1U);
    EXPECT_EQ(rest[0].offset, 30U);
    EXPECT_EQ(rest[0].value, "late0");
}

TEST_F(ConsumerTest, VisitsEveryPartitionWithFewerFetchSlotsThanPartitions) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("wide", 6).ok());
    ConsumerOptions o = group_options("wide", "wide");
    o.max_in_flight_fetches = 2;
    Consumer consumer = make_consumer(o);
    ASSERT_EQ(consumer.assignment().size(), 6U);
    ASSERT_TRUE(consumer.poll(milliseconds(50)).ok());  // positions known, long polls parked
    // Data arrives in the partitions furthest from where fetching started.
    publish(admin, "wide", 5, 3, "five");
    publish(admin, "wide", 4, 3, "four");
    const std::vector<Message> messages = poll_for(consumer, 6, seconds(10));
    ASSERT_EQ(messages.size(), 6U);
    std::set<std::uint32_t> partitions;
    for (const Message& m : messages) {
        partitions.insert(m.partition);
    }
    EXPECT_EQ(partitions, (std::set<std::uint32_t>{4, 5}));
}

TEST_F(ConsumerTest, AppliesTheResetPolicyWhenNothingIsCommitted) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("reset", 1).ok());
    publish(admin, "reset", 0, 5, "old");
    const TopicPartition p0{.topic = "reset", .partition = 0};

    ConsumerOptions latest_options = group_options("tail", "reset");
    latest_options.reset = OffsetReset::latest;
    Consumer latest = make_consumer(latest_options);
    const Result<std::vector<Message>> none = latest.poll(milliseconds(300));
    ASSERT_TRUE(none.ok()) << none.error().to_string();
    EXPECT_TRUE(none->empty());
    EXPECT_EQ(latest.position(p0), std::optional<std::uint64_t>(5));
    publish(admin, "reset", 0, 1, "new");
    const std::vector<Message> fresh = poll_for(latest, 1, seconds(10));
    ASSERT_EQ(fresh.size(), 1U);
    EXPECT_EQ(fresh[0].offset, 5U);

    ConsumerOptions strict_options = group_options("strict", "reset");
    strict_options.reset = OffsetReset::none;
    Consumer strict = make_consumer(strict_options);
    const Result<std::vector<Message>> refused = strict.poll(milliseconds(300));
    EXPECT_EQ(refused.code(), ErrorCode::offset_out_of_range);
    ASSERT_TRUE(strict.seek(p0, 2).ok());
    const std::vector<Message> sought = poll_for(strict, 4, seconds(10));
    ASSERT_EQ(sought.size(), 4U);
    EXPECT_EQ(sought[0].offset, 2U);
    EXPECT_EQ(strict.seek(TopicPartition{.topic = "reset", .partition = 9}, 0).code(),
              ErrorCode::invalid_argument);
}

TEST_F(ConsumerTest, TwoMembersShareTheGroupThroughRebalances) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("shared", 4).ok());
    const ConsumerOptions o = group_options("pair", "shared");
    OwnershipLog log;

    Consumer a = make_consumer(o);
    log.observe(a);
    ASSERT_EQ(a.assignment().size(), 4U);

    Consumer b = make_consumer(o);
    log.observe(b);
    EXPECT_GT(b.generation(), a.generation());
    EXPECT_EQ(b.assignment().size(), 2U);
    // A learns of the new generation from a heartbeat and rejoins in poll().
    ASSERT_TRUE(poll_until(a, [&] { return a.generation() == b.generation(); }, seconds(10)));
    log.observe(a);
    std::set<TopicPartition> owned;
    for (const TopicPartition& tp : a.assignment()) {
        owned.insert(tp);
    }
    for (const TopicPartition& tp : b.assignment()) {
        EXPECT_TRUE(owned.insert(tp).second) << "partition " << tp.partition << " owned twice";
    }
    EXPECT_EQ(owned.size(), 4U);

    for (std::uint32_t p = 0; p < 4; ++p) {
        publish(admin, "shared", p, 25, "m");
    }
    std::set<std::pair<std::uint32_t, std::uint64_t>> seen;
    const auto deadline = Clock::now() + seconds(15);
    while (seen.size() < 100 && Clock::now() < deadline) {
        for (Consumer* c : {&a, &b}) {
            Result<std::vector<Message>> batch = c->poll(milliseconds(50));
            ASSERT_TRUE(batch.ok()) << batch.error().to_string();
            log.observe(*c);
            const std::vector<TopicPartition> mine = c->assignment();
            for (const Message& m : *batch) {
                EXPECT_TRUE(std::ranges::count(
                    mine, TopicPartition{.topic = "shared", .partition = m.partition}))
                    << "a message from a partition the member does not own";
                seen.emplace(m.partition, m.offset);
            }
        }
    }
    EXPECT_EQ(seen.size(), 100U);

    // When B leaves, A takes every partition back.
    ASSERT_TRUE(b.close().ok());
    ASSERT_TRUE(poll_until(a, [&] { return a.assignment().size() == 4; }, seconds(10)));
    log.observe(a);
}

TEST_F(ConsumerTest, CommitsSurviveARestartAndConsumptionResumesWithoutSkipping) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("resume", 1).ok());
    publish(admin, "resume", 0, 40, "r");
    ConsumerOptions o = group_options("resumers", "resume");
    o.session_timeout = seconds(3);
    Consumer consumer = make_consumer(o);
    const std::vector<Message> before = poll_for(consumer, 40, seconds(10));
    ASSERT_EQ(before.size(), 40U);
    // The application finished processing offsets 0..19 only.
    const std::vector<OffsetCommit> progress = {
        OffsetCommit{.topic = "resume", .partition = 0, .offset = 20, .metadata = "halfway"}};
    ASSERT_TRUE(consumer.commit(progress).ok());
    const std::uint64_t generation = consumer.generation();
    const std::string member = consumer.member_id();

    restart_server();

    // The member is unknown to the restarted server: the consumer rejoins as
    // a new member and resumes from the committed position, not from where
    // it had read to.
    const std::vector<Message> after = poll_for(consumer, 20, seconds(15));
    ASSERT_EQ(after.size(), 20U);
    for (std::size_t i = 0; i < after.size(); ++i) {
        EXPECT_EQ(after[i].offset, 20 + i);
        EXPECT_EQ(after[i].value, "r" + std::to_string(20 + i));
    }
    EXPECT_GT(consumer.generation(), generation);
    EXPECT_NE(consumer.member_id(), member);
    const Result<std::vector<CommittedOffset>> committed =
        admin.fetch_committed_offsets("resumers", {});
    ASSERT_TRUE(committed.ok()) << committed.error().to_string();
    ASSERT_EQ(committed->size(), 1U);
    EXPECT_EQ(committed->front().offset, std::optional<std::uint64_t>(20));
    EXPECT_EQ(committed->front().metadata, "halfway");
    ASSERT_TRUE(consumer.commit().ok());
    const Result<std::vector<CommittedOffset>> finished =
        admin.fetch_committed_offsets("resumers", {});
    ASSERT_TRUE(finished.ok());
    EXPECT_EQ(finished->front().offset, std::optional<std::uint64_t>(40));
}

TEST_F(ConsumerTest, SurfacesFencedAndStaleCommits) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("fence", 2).ok());
    ConsumerOptions slow = group_options("fenced", "fence");
    slow.heartbeat_interval = seconds(5);  // A notices rebalances only when it commits
    Consumer a = make_consumer(slow);
    ASSERT_TRUE(a.poll(milliseconds(10)).ok());  // learns its starting positions
    Consumer b = make_consumer(group_options("fenced", "fence"));
    ASSERT_EQ(b.assignment().size(), 1U);

    // A's generation is stale: its commit is refused and its next poll rejoins.
    const std::uint64_t stale = a.generation();
    EXPECT_EQ(a.commit().code(), ErrorCode::rebalance_required);
    ASSERT_TRUE(a.poll(milliseconds(10)).ok());
    EXPECT_EQ(a.generation(), b.generation());
    EXPECT_GT(a.generation(), stale);

    // A commit for B's partition is fenced and changes nothing.
    const std::vector<OffsetCommit> foreign = {OffsetCommit{
        .topic = "fence", .partition = b.assignment()[0].partition, .offset = 0, .metadata = ""}};
    EXPECT_EQ(a.commit(foreign).code(), ErrorCode::fenced);
    EXPECT_EQ(a.generation(), b.generation());
    ASSERT_TRUE(a.commit().ok());
    const Result<std::vector<CommittedOffset>> committed =
        admin.fetch_committed_offsets("fenced", {});
    ASSERT_TRUE(committed.ok());
    ASSERT_EQ(committed->size(), 1U);  // only A's own partition
    EXPECT_EQ(committed->front().partition, a.assignment()[0].partition);
}

TEST_F(ConsumerTest, HeartbeatsKeepTheMemberAliveWhileTheApplicationIsBusy) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("busy", 1).ok());
    ConsumerOptions o = group_options("busy", "busy");
    o.session_timeout = seconds(1);  // the server's minimum lease
    o.heartbeat_interval = milliseconds(200);
    Consumer consumer = make_consumer(o);
    const std::uint64_t generation = consumer.generation();
    std::this_thread::sleep_for(milliseconds(2'500));  // no poll() for 2.5 leases
    ASSERT_TRUE(consumer.commit().ok());
    EXPECT_EQ(consumer.generation(), generation);
}

TEST_F(ConsumerTest, CloseHandsPartitionsOverWithoutWaitingForTheLease) {
    Client admin = connect_client(options());
    ASSERT_TRUE(admin.create_topic("handover", 2).ok());
    ConsumerOptions o = group_options("handover", "handover");
    o.session_timeout = seconds(60);  // expiry cannot be what moves the partitions
    Consumer a = make_consumer(o);
    Consumer b = make_consumer(o);
    ASSERT_TRUE(poll_until(a, [&] { return a.generation() == b.generation(); }, seconds(10)));
    ASSERT_EQ(a.assignment().size(), 1U);
    const auto start = Clock::now();
    ASSERT_TRUE(b.close().ok());
    ASSERT_TRUE(poll_until(a, [&] { return a.assignment().size() == 2; }, seconds(10)));
    EXPECT_LT(Clock::now() - start, seconds(5));
}

TEST_F(ConsumerTest, RejectsInvalidOptions) {
    ConsumerOptions o = group_options("", "t");
    EXPECT_EQ(Consumer::create(options(), o).code(), ErrorCode::invalid_argument);
    o = group_options("g", "t");
    o.topics.clear();
    EXPECT_EQ(Consumer::create(options(), o).code(), ErrorCode::invalid_argument);
    o = group_options("g", "t");
    o.heartbeat_interval = o.session_timeout;
    EXPECT_EQ(Consumer::create(options(), o).code(), ErrorCode::invalid_argument);
}

}  // namespace
}  // namespace rivet::test
