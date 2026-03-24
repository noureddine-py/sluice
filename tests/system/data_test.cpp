// Acceptance scenarios about data and consumer positions over the wire
// (spec section 17: scenarios 4, 5, 6, 7 and 13).

#include <csignal>
#include <latch>
#include <map>
#include <mutex>
#include <set>
#include <thread>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "system/system_fixture.hpp"

namespace rivet::test {
namespace {

using ::testing::AnyOf;

// A payload that is unmistakably producer `p`'s record `r` of batch `b`,
// with bytes a text format would mangle (NUL, 0xFF, newlines).
std::string payload(int p, int b, int r) {
    std::string s =
        "p" + std::to_string(p) + "-b" + std::to_string(b) + "-r" + std::to_string(r) + "|";
    for (int i = 0; i < 24; ++i) {
        s.push_back(static_cast<char>((p * 131 + b * 31 + r * 7 + i * 13) & 0xFF));
    }
    s.push_back('\0');
    s.push_back('\n');
    return s;
}

// Scenarios 4 and 5.
TEST_F(SystemTest, ConcurrentProducersAreReadBackInOrderPerPartition) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    constexpr std::uint32_t kPartitions = 4;
    constexpr int kProducers = 2;
    constexpr int kBatches = 40;
    constexpr int kRecords = 3;
    {
        auto admin = connect(rivetd->port());
        ASSERT_TRUE(admin.ok()) << admin.error().to_string();
        ASSERT_TRUE(admin->create_topic("events", kPartitions).ok());
    }

    struct Ack {
        int producer;
        int batch;
        std::uint64_t base_offset;
    };
    std::mutex mu;
    std::map<std::uint32_t, std::vector<Ack>> acks;  // per partition
    std::latch go(kProducers);
    std::vector<std::thread> producers;
    producers.reserve(kProducers);
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p] {
            auto client = connect(rivetd->port());
            go.arrive_and_wait();
            ASSERT_TRUE(client.ok()) << client.error().to_string();
            for (int b = 0; b < kBatches; ++b) {
                const auto partition = static_cast<std::uint32_t>(b) % kPartitions;
                std::vector<std::string> values;
                values.reserve(kRecords);
                for (int r = 0; r < kRecords; ++r) {
                    values.push_back(payload(p, b, r));
                }
                const auto ack = publish(*client, "events", partition, values);
                ASSERT_TRUE(ack.ok()) << ack.error().to_string();
                EXPECT_EQ(ack->ack_level, AckLevel::durable);
                const std::scoped_lock lock(mu);
                acks[partition].push_back({p, b, ack->base_offset});
            }
        });
    }
    for (std::thread& t : producers) {
        t.join();
    }

    auto consumer = connect(rivetd->port());
    ASSERT_TRUE(consumer.ok()) << consumer.error().to_string();
    std::size_t total = 0;
    for (std::uint32_t partition = 0; partition < kPartitions; ++partition) {
        SCOPED_TRACE("partition " + std::to_string(partition));
        const auto records = read_all(*consumer, "events", partition);
        ASSERT_TRUE(records.ok()) << records.error().to_string();
        total += records->size();
        for (std::size_t i = 0; i < records->size(); ++i) {
            ASSERT_EQ((*records)[i].offset, i) << "offsets are dense and in order";
        }
        // Every acknowledged record is where its acknowledgement said.
        std::map<int, int> last_batch;  // per producer
        for (const Ack& a : acks[partition]) {
            for (int r = 0; r < kRecords; ++r) {
                ASSERT_LT(a.base_offset + static_cast<std::uint64_t>(r), records->size());
                EXPECT_EQ((*records)[a.base_offset + static_cast<std::uint64_t>(r)].value,
                          payload(a.producer, a.batch, r));
            }
        }
        // Each producer's batches appear in the order it sent them.
        std::map<int, std::uint64_t> previous;
        for (const ConsumedRecord& rec : *records) {
            const int p = rec.value[1] - '0';
            if (previous.contains(p)) {
                EXPECT_GT(rec.offset, previous[p]);
            }
            previous[p] = rec.offset;
        }
    }
    EXPECT_EQ(total, static_cast<std::size_t>(kProducers * kBatches * kRecords));
}

// Scenarios 6 and 7: positions committed through the group protocol survive
// an orderly restart and a SIGKILL, and a consumer resumes exactly there.
TEST_F(SystemTest, CommittedPositionsSurviveRestartsAndConsumersResumeWithoutSkipping) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    {
        auto client = connect(rivetd->port());
        ASSERT_TRUE(client.ok()) << client.error().to_string();
        ASSERT_TRUE(client->create_topic("jobs", 1).ok());
        for (int b = 0; b < 4; ++b) {
            std::vector<std::string> values;
            values.reserve(5);
            for (int r = 0; r < 5; ++r) {
                values.push_back(payload(0, b, r));
            }
            ASSERT_TRUE(publish(*client, "jobs", 0, values).ok());
        }
    }
    const auto consume_and_commit = [&](std::uint64_t expected_start, std::uint64_t upto) {
        auto client = connect(rivetd->port());
        ASSERT_TRUE(client.ok()) << client.error().to_string();
        const auto joined = join(*client, "workers", {"jobs"});
        ASSERT_TRUE(joined.ok()) << joined.error().to_string();
        const auto position = committed(*client, "workers", "jobs", 0);
        ASSERT_TRUE(position.ok());
        const std::uint64_t from = position->value_or(0);
        EXPECT_EQ(from, expected_start) << "resumes at the committed position";
        const auto records = read_all(*client, "jobs", 0, from);
        ASSERT_TRUE(records.ok());
        ASSERT_FALSE(records->empty());
        EXPECT_EQ(records->front().offset, from) << "nothing before the position is redelivered";
        EXPECT_EQ(records->front().value,
                  payload(0, static_cast<int>(from / 5), static_cast<int>(from % 5)));
        EXPECT_EQ(records->size(), 20U - from) << "nothing after it is skipped";
        ASSERT_TRUE(commit(*client, "workers", joined->member_id, joined->generation,
                           {{.topic = "jobs", .partition = 0, .offset = upto}})
                        .ok());
    };

    consume_and_commit(0, 10);
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));
    rivetd = start({.create_data_dir = false});
    ASSERT_NE(rivetd, nullptr);
    consume_and_commit(10, 15);

    // An acknowledged commit is durable: it survives SIGKILL too.
    ASSERT_EQ(rivetd->stop(SIGKILL), (ExitStatus{.exited = false, .signal = SIGKILL}));
    rivetd = start({.create_data_dir = false});
    ASSERT_NE(rivetd, nullptr);
    consume_and_commit(15, 20);
}

// Scenario 13: a member holding an older generation cannot commit.
TEST_F(SystemTest, ACommitWithAStaleGenerationIsRejected) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    auto a = connect(rivetd->port());
    auto b = connect(rivetd->port());
    ASSERT_TRUE(a.ok() && b.ok());
    ASSERT_TRUE(a->create_topic("work", 2).ok());
    ASSERT_TRUE(publish(*a, "work", 0, {payload(0, 0, 0)}).ok());
    ASSERT_TRUE(publish(*a, "work", 1, {payload(0, 1, 0)}).ok());

    const auto first = join(*a, "crew", {"work"});
    ASSERT_TRUE(first.ok());
    const auto second = join(*b, "crew", {"work"});
    ASSERT_TRUE(second.ok());
    ASSERT_GT(second->generation, first->generation) << "a join starts a new generation";

    const Status stale = commit(*a, "crew", first->member_id, first->generation,
                                {{.topic = "work", .partition = 0, .offset = 1}});
    EXPECT_EQ(stale.code(), ErrorCode::rebalance_required) << stale.error().to_string();
    EXPECT_FALSE(committed(*a, "crew", "work", 0).value().has_value())
        << "the rejected commit persisted nothing";

    // B owns at least one partition in the current generation and may commit it.
    ASSERT_FALSE(second->assignment.empty());
    const std::uint32_t owned = second->assignment.front().partition;
    EXPECT_TRUE(commit(*b, "crew", second->member_id, second->generation,
                       {{.topic = "work", .partition = owned, .offset = 1}})
                    .ok());

    // Generations do not survive a restart: the old member and generation are refused.
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));
    rivetd = start({.create_data_dir = false});
    ASSERT_NE(rivetd, nullptr);
    auto c = connect(rivetd->port());
    ASSERT_TRUE(c.ok()) << c.error().to_string();
    const Status after = commit(*c, "crew", second->member_id, second->generation,
                                {{.topic = "work", .partition = owned, .offset = 1}});
    EXPECT_THAT(after.code(), AnyOf(ErrorCode::unknown_member, ErrorCode::fenced));
    EXPECT_EQ(committed(*c, "crew", "work", owned).value(), std::optional<std::uint64_t>(1))
        << "the commit made before the restart survives";
}

}  // namespace
}  // namespace rivet::test
