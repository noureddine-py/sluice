// Acceptance scenario 17 (spec section 17): rivet-admin backs up a stopped
// server's data directory, restores it into a new one, and rivetd on the
// restored directory serves the same topics, records and positions.

#include <csignal>
#include <map>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "system/system_fixture.hpp"

namespace rivet::test {
namespace {

using ::testing::HasSubstr;

struct Observed {
    std::map<std::string, protocol::TopicConfig> configs;
    std::map<std::pair<std::string, std::uint32_t>, std::vector<ConsumedRecord>> records;
    std::map<std::pair<std::string, std::uint32_t>, std::optional<std::uint64_t>> positions;
};

Observed observe(WireSession& session) {
    Observed out;
    for (const auto& [topic, partitions] :
         std::vector<std::pair<std::string, std::uint32_t>>{{"orders", 2}, {"zipped", 1}}) {
        const auto described = session.describe(topic);
        EXPECT_TRUE(described.ok());
        if (described.ok()) {
            out.configs[topic] = described->config;
        }
        for (std::uint32_t p = 0; p < partitions; ++p) {
            auto records = session.read_all(topic, p);
            EXPECT_TRUE(records.ok());
            out.records[{topic, p}] =
                records.ok() ? std::move(records).value() : std::vector<ConsumedRecord>{};
            const auto position = session.committed("billing", topic, p);
            EXPECT_TRUE(position.ok());
            out.positions[{topic, p}] = position.value_or(std::nullopt);
        }
    }
    return out;
}

TEST_F(SystemTest, ABackupRestoredIntoANewDirectoryServesTheSameDataAndPositions) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    Observed before;
    {
        auto session = WireSession::open(rivetd->port());
        ASSERT_TRUE(session->create_topic("orders", 2).ok());
        ASSERT_TRUE(
            session->create_topic("zipped", 1, {.durability = protocol::Durability::os_buffered})
                .ok());
        for (int b = 0; b < 12; ++b) {
            const std::string text = "batch-" + std::to_string(b) + std::string(64, 'x');
            ASSERT_TRUE(
                session->publish("orders", static_cast<std::uint32_t>(b % 2), {text, text + "!"})
                    .ok());
            ASSERT_TRUE(
                session->publish("zipped", 0, {text, text, text}, record::Compression::zstd).ok());
        }
        const auto member = session->join("billing", {"orders", "zipped"});
        ASSERT_TRUE(member.ok());
        ASSERT_TRUE(session
                        ->commit("billing", member->member_id, member->generation,
                                 {{.topic = "orders", .partition = 0, .offset = 5},
                                  {.topic = "orders", .partition = 1, .offset = 3},
                                  {.topic = "zipped", .partition = 0, .offset = 20}})
                        .ok());
        before = observe(*session);
    }
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));

    const std::string backup = (tmp_ / "backup").string();
    const std::string restored = (tmp_ / "restored").string();
    CommandOutput r = run_command(RIVET_ADMIN_PATH, {"backup", data_.string(), backup});
    ASSERT_EQ(r.status, (ExitStatus{.exited = true, .code = 0})) << r.err;
    r = run_command(RIVET_ADMIN_PATH, {"backup", "--verify", backup});
    ASSERT_EQ(r.status, (ExitStatus{.exited = true, .code = 0})) << r.out;
    r = run_command(RIVET_ADMIN_PATH, {"restore", backup, restored});
    ASSERT_EQ(r.status, (ExitStatus{.exited = true, .code = 0})) << r.err;
    r = run_command(RIVET_ADMIN_PATH, {"verify", restored});
    EXPECT_EQ(r.status, (ExitStatus{.exited = true, .code = 0})) << r.out;

    auto served = start({.data_dir = restored, .create_data_dir = false});
    ASSERT_NE(served, nullptr);
    const Observed after = observe(*WireSession::open(served->port()));
    EXPECT_EQ(after.configs, before.configs);
    EXPECT_EQ(after.records, before.records) << "same records at the same offsets";
    EXPECT_EQ(after.positions, before.positions);
    EXPECT_EQ(before.records.at({"zipped", 0}).size(), 36U);
    EXPECT_EQ(before.positions.at({"orders", 0}), std::optional<std::uint64_t>(5));

    // The backup is refused while a server holds the directory.
    auto original = start({.create_data_dir = false});
    ASSERT_NE(original, nullptr);
    r = run_command(RIVET_ADMIN_PATH, {"backup", data_.string(), (tmp_ / "second").string()});
    EXPECT_EQ(r.status, (ExitStatus{.exited = true, .code = 3}));
    EXPECT_THAT(r.err, HasSubstr("pid " + std::to_string(original->pid())));
}

}  // namespace
}  // namespace rivet::test
