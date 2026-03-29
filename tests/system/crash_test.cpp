// Acceptance scenarios about crashes and damaged storage
// (spec section 17: scenarios 8, 9 and 10).

#include <algorithm>
#include <atomic>
#include <charconv>
#include <csignal>
#include <cstdlib>
#include <format>
#include <fstream>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <thread>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "support/file_damage.hpp"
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

// A non-negative integer from the environment, or `fallback` when unset.
std::uint64_t env_or(const char* name, std::uint64_t fallback) {
    const char* raw = std::getenv(name);  // NOLINT(concurrency-mt-unsafe): no other thread yet
    if (raw == nullptr || *raw == '\0') {
        return fallback;
    }
    const std::string_view text(raw);
    std::uint64_t value = 0;
    const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc() || end != text.data() + text.size()) {
        ADD_FAILURE() << name << " is not a non-negative integer: " << text;
        return fallback;
    }
    return value;
}

// Scenario 8: SIGKILL while producers are publishing, at seeded points. Every
// publish acknowledged before the kill is present after the restart, with
// the same bytes at the same offsets; nothing that was never sent appears.
// Seeds 1 to 3 by default; RIVET_SIGKILL_SEED (the first) and
// RIVET_SIGKILL_SEEDS (how many) widen the campaign, as the nightly soak
// does. A failure names its seed: rerun with RIVET_SIGKILL_SEED=<seed>
// RIVET_SIGKILL_SEEDS=1.
TEST_F(SystemTest, AcknowledgedPublishesSurviveSigkillAtSeededPoints) {
    constexpr std::uint32_t kPartitions = 2;
    constexpr int kProducers = 2;
    const std::uint64_t first = env_or("RIVET_SIGKILL_SEED", 1);
    const std::uint64_t count = env_or("RIVET_SIGKILL_SEEDS", 3);
    RecordProperty("first_seed", std::to_string(first));
    RecordProperty("seeds", std::to_string(count));
    for (std::uint64_t seed = first; seed < first + count; ++seed) {
        // Kill after 20..319 acknowledgements; mt19937_64's sequence is fixed
        // by the standard, so a seed names the same kill point everywhere.
        const std::size_t kill_after = 20 + std::mt19937_64(seed)() % 300;
        SCOPED_TRACE(std::format("seed {}: SIGKILL after {} acknowledgements", seed, kill_after));
        const fs::path data = tmp_ / std::format("data-{}", seed);
        auto rivetd = start({.data_dir = data});
        ASSERT_NE(rivetd, nullptr);
        // Small segments, so some kills land in the middle of a roll.
        std::vector<Client> clients;
        for (int p = 0; p <= kProducers; ++p) {
            auto client = connect(rivetd->port());
            ASSERT_TRUE(client.ok()) << client.error().to_string();
            clients.push_back(std::move(client).value());
        }
        ASSERT_TRUE(clients[kProducers]
                        .create_topic("durable", kPartitions, TopicSettings{.segment_bytes = 4096})
                        .ok());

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
                Client& client = clients[static_cast<std::size_t>(p)];
                for (int b = 0; !killed.load(); ++b) {
                    const auto partition = static_cast<std::uint32_t>(b + p) % kPartitions;
                    std::vector<std::string> values{value(seed, p, b, 0), value(seed, p, b, 1)};
                    {
                        const std::scoped_lock lock(mu);
                        sent.insert(values.begin(), values.end());
                    }
                    const auto ack = publish(client, "durable", partition, values);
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
        // Fails at once any publish still waiting to reconnect.
        for (Client& client : clients) {
            client.close();
        }
        for (std::thread& t : producers) {
            t.join();
        }
        ASSERT_TRUE(reached) << rivetd->describe();
        ASSERT_EQ(status, (ExitStatus{.exited = false, .signal = SIGKILL}));

        rivetd = start({.data_dir = data, .create_data_dir = false});
        ASSERT_NE(rivetd, nullptr);
        auto reader = connect(rivetd->port());
        ASSERT_TRUE(reader.ok()) << reader.error().to_string();
        std::map<std::uint32_t, std::vector<ConsumedRecord>> logs;
        for (std::uint32_t partition = 0; partition < kPartitions; ++partition) {
            auto records = read_all(*reader, "durable", partition);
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
    auto client = connect(rivetd->port());
    ASSERT_TRUE(client.ok()) << client.error().to_string();
    const auto created = client->create_topic("tail", 1);
    ASSERT_TRUE(created.ok());
    for (int b = 0; b < 10; ++b) {
        ASSERT_TRUE(publish(*client, "tail", 0, {value(9, 0, b, 0)}).ok());
    }
    client->close();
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
    auto reader = connect(rivetd->port());
    ASSERT_TRUE(reader.ok()) << reader.error().to_string();
    const auto records = read_all(*reader, "tail", 0);
    ASSERT_TRUE(records.ok());
    ASSERT_EQ(records->size(), 10U);
    EXPECT_EQ(records->back().value, value(9, 0, 9, 0));
}

// Scenario 10: damage in the middle of a log fails that partition only.
TEST_F(SystemTest, MidLogCorruptionMakesOnlyThatPartitionUnavailable) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    auto client = connect(rivetd->port());
    ASSERT_TRUE(client.ok()) << client.error().to_string();
    const auto created = client->create_topic("split", 2);
    ASSERT_TRUE(created.ok());
    for (int b = 0; b < 5; ++b) {
        ASSERT_TRUE(publish(*client, "split", 0, {value(10, 0, b, 0)}).ok());
        ASSERT_TRUE(publish(*client, "split", 1, {value(10, 1, b, 0)}).ok());
    }
    client->close();
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));

    // Inside the first batch's records; four valid batches follow.
    test::flip_byte(active_segment(data_, created->topic_id, 0), 32 + 64 + 10);

    RivetdProcess damaged(tmp_.path(), {.data_dir = data_, .create_data_dir = false});
    ASSERT_TRUE(damaged.wait_listening()) << damaged.describe();
    const HttpResponse ready = http_get(damaged.metrics_port(), "/readyz");
    EXPECT_EQ(ready.status, 503);
    EXPECT_THAT(ready.body, HasSubstr("partition split/0 failed"));
    EXPECT_THAT(http_get(damaged.metrics_port(), "/metrics").body,
                HasSubstr("rivet_topic_failed_partitions{topic=\"split\"} 1"));

    auto served = connect(damaged.port());
    ASSERT_TRUE(served.ok()) << served.error().to_string();
    EXPECT_EQ(served->fetch("split", 0, 0).code(), ErrorCode::partition_unavailable);
    EXPECT_EQ(publish(*served, "split", 0, {"x"}).code(), ErrorCode::partition_unavailable);
    const auto healthy = read_all(*served, "split", 1);
    ASSERT_TRUE(healthy.ok()) << healthy.error().to_string();
    EXPECT_EQ(healthy->size(), 5U) << "the other partition serves";
    EXPECT_TRUE(publish(*served, "split", 1, {"still writable"}).ok());

    const CommandOutput verify =
        run_command(RIVET_ADMIN_PATH, {"verify", "--no-lock", data_.string()});
    EXPECT_EQ(verify.status, (ExitStatus{.exited = true, .code = 1}));
    EXPECT_THAT(verify.out, HasSubstr("mid-log corruption"));
}

}  // namespace
}  // namespace rivet::test
