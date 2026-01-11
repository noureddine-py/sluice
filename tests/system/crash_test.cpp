// Acceptance scenarios about crashes and damaged storage
// (spec section 17: scenarios 8, 9 and 10).

#include <algorithm>
#include <atomic>
#include <csignal>
#include <format>
#include <fstream>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <thread>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "system/system_fixture.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using ::testing::HasSubstr;

fs::path active_segment(const fs::path& data, std::uint64_t topic_id, std::uint32_t partition) {
    std::vector<fs::path> segments;
    for (const auto& e : fs::directory_iterator(data / "topics" / std::to_string(topic_id)
                                                / std::to_string(partition))) {
        if (e.path().extension() == ".log") {
            segments.push_back(e.path());
        }
    }
    std::sort(segments.begin(), segments.end());
    EXPECT_FALSE(segments.empty());
    return segments.empty() ? fs::path() : segments.back();
}

std::string value(std::uint64_t seed, int producer, int batch, int record) {
    std::string s = std::format("s{}-p{}-b{}-r{}|", seed, producer, batch, record);
    for (int i = 0; i < 16; ++i) {
        s.push_back(static_cast<char>(
            (seed * 17 + static_cast<std::uint64_t>(batch) * 5 + static_cast<std::uint64_t>(i))
            & 0xFF));
    }
    return s;
}

// Scenario 8: SIGKILL while producers are publishing, at seeded points. Every
// publish acknowledged before the kill is present after the restart, with
// the same bytes at the same offsets; nothing that was never sent appears.
TEST_F(SystemTest, AcknowledgedPublishesSurviveSigkillAtSeededPoints) {
    constexpr std::uint32_t kPartitions = 2;
    constexpr int kProducers = 2;
    for (const std::uint64_t seed : {1U, 2U, 3U}) {
        // Kill after 20..319 acknowledgements; mt19937_64's sequence is fixed
        // by the standard, so a seed names the same kill point everywhere.
        const std::size_t kill_after = 20 + std::mt19937_64(seed)() % 300;
        SCOPED_TRACE(std::format("seed {}: SIGKILL after {} acknowledgements", seed, kill_after));
        const fs::path data = tmp_ / std::format("data-{}", seed);
        auto rivetd = start({.data_dir = data});
        ASSERT_NE(rivetd, nullptr);
        // Small segments, so some kills land in the middle of a roll.
        const auto created =
            WireSession::open(rivetd->port())
                ->create_topic("durable", kPartitions, {.segment_bytes = std::uint64_t{4096}});
        ASSERT_TRUE(created.ok());

        struct Ack {
            std::uint32_t partition;
            std::uint64_t base_offset;
            std::vector<std::string> values;
        };
        std::mutex mu;
        std::vector<Ack> acks;
        std::set<std::string> sent;
        std::atomic<bool> killed{false};
        std::vector<std::thread> producers;
        producers.reserve(kProducers);
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&, p] {
                auto session = WireSession::open(rivetd->port());
                for (int b = 0; session && !killed.load(); ++b) {
                    const auto partition = static_cast<std::uint32_t>(b + p) % kPartitions;
                    std::vector<std::string> values{value(seed, p, b, 0), value(seed, p, b, 1)};
                    {
                        const std::scoped_lock lock(mu);
                        sent.insert(values.begin(), values.end());
                    }
                    const auto ack = session->publish("durable", partition, values);
                    if (!ack.ok()) {
                        return;  // the server is gone
                    }
                    const std::scoped_lock lock(mu);
                    acks.push_back({partition, ack->base_offset, std::move(values)});
                }
            });
        }
        const bool reached = eventually([&] {
            const std::scoped_lock lock(mu);
            return acks.size() >= kill_after;
        });
        const auto status = rivetd->stop(SIGKILL);
        killed.store(true);
        for (std::thread& t : producers) {
            t.join();
        }
        ASSERT_TRUE(reached) << rivetd->describe();
        ASSERT_EQ(status, (ExitStatus{.exited = false, .signal = SIGKILL}));

        rivetd = start({.data_dir = data, .create_data_dir = false});
        ASSERT_NE(rivetd, nullptr);
        auto reader = WireSession::open(rivetd->port());
        std::map<std::uint32_t, std::vector<ConsumedRecord>> logs;
        for (std::uint32_t partition = 0; partition < kPartitions; ++partition) {
            auto records = reader->read_all("durable", partition);
            ASSERT_TRUE(records.ok()) << records.error().to_string();
            for (std::size_t i = 0; i < records->size(); ++i) {
                ASSERT_EQ((*records)[i].offset, i);
                EXPECT_TRUE(sent.contains((*records)[i].value)) << "a record nobody sent";
            }
            logs[partition] = std::move(records).value();
        }
        for (const Ack& a : acks) {
            const auto& log = logs[a.partition];
            for (std::size_t r = 0; r < a.values.size(); ++r) {
                ASSERT_LT(a.base_offset + r, log.size())
                    << "acknowledged offset " << a.base_offset + r << " lost";
                EXPECT_EQ(log[a.base_offset + r].value, a.values[r]);
            }
        }
        RecordProperty(std::format("seed{}_acknowledged", seed), std::to_string(acks.size()));
        if (HasFailure()) {
            return;
        }
    }
}

// Scenario 9: a torn tail left while the server was stopped is reported by
// rivet-admin and truncated by startup, keeping every complete batch.
TEST_F(SystemTest, ATornTailIsTruncatedAtRestart) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    auto session = WireSession::open(rivetd->port());
    const auto created = session->create_topic("tail", 1);
    ASSERT_TRUE(created.ok());
    for (int b = 0; b < 10; ++b) {
        ASSERT_TRUE(session->publish("tail", 0, {value(9, 0, b, 0)}).ok());
    }
    session.reset();
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));

    const fs::path segment = active_segment(data_, created->topic_id, 0);
    const auto intact_size = fs::file_size(segment);
    std::ofstream(segment, std::ios::binary | std::ios::app) << std::string(25, 'R');

    const CommandOutput verify = run_command(RIVET_ADMIN_PATH, {"verify", data_.string()});
    EXPECT_EQ(verify.status, (ExitStatus{.exited = true, .code = 1})) << verify.out << verify.err;
    EXPECT_THAT(verify.out, HasSubstr("torn tail"));
    EXPECT_THAT(verify.out, HasSubstr("truncates 25 bytes"));

    rivetd = start({.create_data_dir = false});
    ASSERT_NE(rivetd, nullptr);
    EXPECT_EQ(fs::file_size(segment), intact_size) << "startup cut the tail";
    EXPECT_THAT(rivetd->stderr_text(), HasSubstr("event=partition_recovery_note"));
    const auto records = WireSession::open(rivetd->port())->read_all("tail", 0);
    ASSERT_TRUE(records.ok());
    ASSERT_EQ(records->size(), 10U);
    EXPECT_EQ(records->back().value, value(9, 0, 9, 0));
}

// Scenario 10: damage in the middle of a log fails that partition only.
TEST_F(SystemTest, MidLogCorruptionMakesOnlyThatPartitionUnavailable) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    auto session = WireSession::open(rivetd->port());
    const auto created = session->create_topic("split", 2);
    ASSERT_TRUE(created.ok());
    for (int b = 0; b < 5; ++b) {
        ASSERT_TRUE(session->publish("split", 0, {value(10, 0, b, 0)}).ok());
        ASSERT_TRUE(session->publish("split", 1, {value(10, 1, b, 0)}).ok());
    }
    session.reset();
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));

    // Inside the first batch's records; four valid batches follow.
    {
        std::fstream f(active_segment(data_, created->topic_id, 0),
                       std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(32 + 64 + 10);
        f.put('\x7F');
    }

    RivetdProcess damaged(tmp_.path(), {.data_dir = data_, .create_data_dir = false});
    ASSERT_TRUE(damaged.wait_listening()) << damaged.describe();
    const HttpResponse ready = http_get(damaged.metrics_port(), "/readyz");
    EXPECT_EQ(ready.status, 503);
    EXPECT_THAT(ready.body, HasSubstr("partition split/0 failed"));
    EXPECT_THAT(http_get(damaged.metrics_port(), "/metrics").body,
                HasSubstr("rivet_topic_failed_partitions{topic=\"split\"} 1"));

    auto client = WireSession::open(damaged.port());
    ASSERT_NE(client, nullptr);
    EXPECT_EQ(client->fetch("split", 0, 0).code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(client->publish("split", 0, {"x"}).code(), ErrorCode::partition_unavailable);
    const auto healthy = client->read_all("split", 1);
    ASSERT_TRUE(healthy.ok()) << healthy.error().to_string();
    EXPECT_EQ(healthy->size(), 5U) << "the other partition serves";
    EXPECT_TRUE(client->publish("split", 1, {"still writable"}).ok());

    const CommandOutput verify =
        run_command(RIVET_ADMIN_PATH, {"verify", "--no-lock", data_.string()});
    EXPECT_EQ(verify.status, (ExitStatus{.exited = true, .code = 1}));
    EXPECT_THAT(verify.out, HasSubstr("mid-log corruption"));
}

}  // namespace
}  // namespace rivet::test
