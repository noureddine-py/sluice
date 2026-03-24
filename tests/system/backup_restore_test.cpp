// Acceptance scenario 17 (spec section 17): rivet-admin backs up a stopped
// server's data directory, restores it into a new one, and rivetd on the
// restored directory serves the same topics, records and positions.

#include <csignal>
#include <fstream>
#include <future>
#include <map>
#include <sstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/producer.hpp>

#include "system/system_fixture.hpp"

namespace rivet::test {
namespace {

using ::testing::HasSubstr;

struct Observed {
    std::map<std::string, TopicConfig> configs;
    std::map<std::pair<std::string, std::uint32_t>, std::vector<ConsumedRecord>> records;
    std::map<std::pair<std::string, std::uint32_t>, std::optional<std::uint64_t>> positions;
};

Observed observe(Client& client) {
    Observed out;
    for (const auto& [topic, partitions] :
         std::vector<std::pair<std::string, std::uint32_t>>{{"orders", 2}, {"zipped", 1}}) {
        const auto described = client.describe_topic(topic);
        EXPECT_TRUE(described.ok());
        if (described.ok()) {
            out.configs[topic] = described->config;
        }
        for (std::uint32_t p = 0; p < partitions; ++p) {
            auto records = read_all(client, topic, p);
            EXPECT_TRUE(records.ok());
            out.records[{topic, p}] =
                records.ok() ? std::move(records).value() : std::vector<ConsumedRecord>{};
            const auto position = committed(client, "billing", topic, p);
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
    std::uint64_t zipped_id = 0;
    {
        auto client = connect(rivetd->port());
        ASSERT_TRUE(client.ok()) << client.error().to_string();
        ASSERT_TRUE(client->create_topic("orders", 2).ok());
        const auto zipped_topic =
            client->create_topic("zipped", 1, TopicSettings{.durability = Durability::os_buffered});
        ASSERT_TRUE(zipped_topic.ok());
        zipped_id = zipped_topic->topic_id;
        // zstd batches come from the Producer: the restore must carry them unchanged.
        auto zipper = Producer::create(client_options(rivetd->port()),
                                       ProducerOptions{.compression = Compression::zstd});
        ASSERT_TRUE(zipper.ok()) << zipper.error().to_string();
        std::vector<std::future<Result<RecordMetadata>>> zipped;
        for (int b = 0; b < 12; ++b) {
            const std::string text = "batch-" + std::to_string(b) + std::string(64, 'x');
            ASSERT_TRUE(
                publish(*client, "orders", static_cast<std::uint32_t>(b % 2), {text, text + "!"})
                    .ok());
            for (int r = 0; r < 3; ++r) {
                zipped.push_back(zipper->send("zipped", 0, Record{.value = text}));
            }
        }
        ASSERT_TRUE(zipper->flush(kRequestTimeout).ok());
        for (auto& f : zipped) {
            const auto sent = f.get();
            ASSERT_TRUE(sent.ok()) << sent.error().to_string();
        }
        zipper->close();
        const auto member = join(*client, "billing", {"orders", "zipped"});
        ASSERT_TRUE(member.ok());
        ASSERT_TRUE(commit(*client, "billing", member->member_id, member->generation,
                           {{.topic = "orders", .partition = 0, .offset = 5},
                            {.topic = "orders", .partition = 1, .offset = 3},
                            {.topic = "zipped", .partition = 0, .offset = 20}})
                        .ok());
        before = observe(*client);
    }
    ASSERT_EQ(rivetd->stop(SIGTERM), (ExitStatus{.exited = true, .code = 0}));
    // The values repeat 64 'x's: a segment holding them in plain text was
    // not compressed.
    for (const auto& e :
         std::filesystem::directory_iterator(data_ / "topics" / std::to_string(zipped_id) / "0")) {
        if (e.path().extension() == ".log") {
            std::ifstream in(e.path(), std::ios::binary);
            std::ostringstream bytes;
            bytes << in.rdbuf();
            EXPECT_EQ(bytes.str().find(std::string(64, 'x')), std::string::npos)
                << e.path() << " holds uncompressed records";
        }
    }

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
    auto reader = connect(served->port());
    ASSERT_TRUE(reader.ok()) << reader.error().to_string();
    const Observed after = observe(*reader);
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
