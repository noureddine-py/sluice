#include "catalog/catalog.hpp"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include <gtest/gtest.h>

#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::catalog {
namespace {

class CatalogTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_;
    std::filesystem::path root_ = tmp_ / "data";
    test::ManualClock clock_;
    CatalogOptions options_{};

    struct Opened {
        std::unique_ptr<DataDirectory> dir;
        std::unique_ptr<Catalog> catalog;
        CatalogRecovery recovery;
    };

    Opened open() {
        Opened o;
        auto dir = DataDirectory::open(fs_, root_, DataDirectoryMode::create_if_missing);
        EXPECT_TRUE(dir.ok()) << dir.error().to_string();
        o.dir = std::move(dir).value();
        auto cat = Catalog::open(*o.dir, clock_, options_, o.recovery);
        EXPECT_TRUE(cat.ok()) << cat.error().to_string();
        if (cat.ok()) {
            o.catalog = std::move(cat).value();
        }
        return o;
    }

    Result<std::unique_ptr<Catalog>> try_open(std::unique_ptr<DataDirectory>& dir) {
        auto d = DataDirectory::open(fs_, root_, DataDirectoryMode::create_if_missing);
        if (!d.ok()) {
            return std::move(d).error();
        }
        dir = std::move(d).value();
        CatalogRecovery rec;
        return Catalog::open(*dir, clock_, options_, rec);
    }
};

TEST_F(CatalogTest, DataDirectoryInitialisesAndRefusesForeignDirectories) {
    EXPECT_EQ(DataDirectory::open(fs_, root_, DataDirectoryMode::open_existing).code(),
              ErrorCode::not_found);
    {
        auto dir = DataDirectory::open(fs_, root_, DataDirectoryMode::create_if_missing);
        ASSERT_TRUE(dir.ok());
        EXPECT_TRUE(fs_.exists(root_ / "FORMAT").value());
        EXPECT_TRUE(fs_.exists((*dir)->metadata_log_dir()).value());
        EXPECT_EQ((*dir)->partition_dir(12, 3), root_ / "topics" / "12" / "3");
    }
    EXPECT_TRUE(DataDirectory::open(fs_, root_, DataDirectoryMode::open_existing).ok());

    const auto foreign = tmp_ / "foreign";
    ASSERT_TRUE(fs_.create_directory(foreign).ok());
    ASSERT_TRUE(fs_.open(foreign / "precious.txt", io::OpenMode::create_exclusive).ok());
    const auto refused = DataDirectory::open(fs_, foreign, DataDirectoryMode::create_if_missing);
    EXPECT_EQ(refused.code(), ErrorCode::invalid_argument);
    EXPECT_FALSE(fs_.exists(foreign / "FORMAT").value());
}

TEST_F(CatalogTest, DataDirectoryRefusesNewerFormat) {
    { ASSERT_TRUE(DataDirectory::open(fs_, root_, DataDirectoryMode::create_if_missing).ok()); }
    ASSERT_TRUE(
        io::write_file_atomically(fs_, root_ / "FORMAT", as_bytes("rivet-data-directory 2\n"))
            .ok());
    EXPECT_EQ(DataDirectory::open(fs_, root_, DataDirectoryMode::open_existing).code(),
              ErrorCode::unsupported_format);
}

TEST_F(CatalogTest, SecondOwnerOfDataDirectoryIsRejected) {
    auto first = DataDirectory::open(fs_, root_, DataDirectoryMode::create_if_missing);
    ASSERT_TRUE(first.ok());
    EXPECT_EQ(DataDirectory::open(fs_, root_, DataDirectoryMode::open_existing).code(),
              ErrorCode::unavailable);
    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        const auto other =
            DataDirectory::open(io::posix_file_system(), root_, DataDirectoryMode::open_existing);
        ::_exit(other.code() == ErrorCode::unavailable ? 0 : 1);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

TEST_F(CatalogTest, CreateFindListAndPersistTopics) {
    TopicConfig config;
    config.retention_ms = 60'000;
    {
        auto o = open();
        EXPECT_EQ(o.recovery.incarnation, 1U);
        const auto created = o.catalog->create_topic("orders", 4, config);
        ASSERT_TRUE(created.ok()) << created.error().to_string();
        EXPECT_EQ(created->id, 1U);
        EXPECT_EQ(created->partitions, 4U);
        for (std::uint32_t p = 0; p < 4; ++p) {
            EXPECT_TRUE(fs_.exists(o.dir->partition_dir(1, p)).value());
        }
        ASSERT_TRUE(o.catalog->create_topic("events", 1, TopicConfig{}).ok());
        EXPECT_EQ(o.catalog->create_topic("orders", 1, config).code(), ErrorCode::already_exists);
        EXPECT_EQ(o.catalog->create_topic("bad/name", 1, config).code(),
                  ErrorCode::invalid_argument);
        EXPECT_EQ(o.catalog->create_topic("zero", 0, config).code(), ErrorCode::invalid_argument);
        EXPECT_EQ(o.catalog->list_topics().size(), 2U);
    }
    auto o = open();
    EXPECT_EQ(o.recovery.incarnation, 2U) << "every start records a new incarnation";
    EXPECT_GT(o.recovery.entries_replayed, 0U);
    const auto orders = o.catalog->find_topic("orders");
    ASSERT_TRUE(orders.has_value());
    EXPECT_EQ(orders->config, config);
    EXPECT_EQ(orders->partitions, 4U);
    EXPECT_EQ(o.catalog->create_topic("third", 1, config)->id, 3U);
}

TEST_F(CatalogTest, UpdateConfigRejectsImmutableFields) {
    auto o = open();
    ASSERT_TRUE(o.catalog->create_topic("t", 1, TopicConfig{}).ok());
    TopicConfig c;
    c.retention_ms = 1000;
    ASSERT_TRUE(o.catalog->update_topic_config("t", c).ok());
    EXPECT_EQ(o.catalog->find_topic("t")->config.retention_ms, 1000);
    c.durability = storage::Durability::os_buffered;
    EXPECT_EQ(o.catalog->update_topic_config("t", c).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(o.catalog->update_topic_config("missing", TopicConfig{}).code(),
              ErrorCode::unknown_topic);
}

TEST_F(CatalogTest, PartitionsAreAddedDurablyAndNeverRemoved) {
    std::uint64_t id = 0;
    {
        auto o = open();
        id = o.catalog->create_topic("grows", 2, TopicConfig{}).value().id;
        const auto grown = o.catalog->add_partitions("grows", 5);
        ASSERT_TRUE(grown.ok()) << grown.error().to_string();
        EXPECT_EQ(grown->partitions, 5U);
        EXPECT_EQ(grown->id, id) << "the same topic, not a new one";
        EXPECT_EQ(o.catalog->find_topic("grows")->partitions, 5U);

        const auto same = o.catalog->add_partitions("grows", 5);
        EXPECT_EQ(same.code(), ErrorCode::invalid_argument);
        EXPECT_NE(same.error().message().find("can only be added"), std::string::npos);
        EXPECT_EQ(o.catalog->add_partitions("grows", 3).code(), ErrorCode::invalid_argument);
        EXPECT_EQ(o.catalog->add_partitions("grows", kMaxPartitionsPerTopic + 1).code(),
                  ErrorCode::invalid_argument);
        EXPECT_EQ(o.catalog->add_partitions("missing", 8).code(), ErrorCode::unknown_topic);
        // A position on a new partition is accepted.
        ASSERT_TRUE(
            o.catalog->commit_offsets("g", std::vector<OffsetCommit>{{id, 4, 7, 1, ""}}).ok());
    }
    {
        auto o = open();  // replayed from the metadata log
        EXPECT_FALSE(o.recovery.snapshot_loaded);
        EXPECT_EQ(o.catalog->find_topic("grows")->partitions, 5U);
        ASSERT_TRUE(o.catalog->snapshot().ok());
        ASSERT_TRUE(o.catalog->add_partitions("grows", 6).ok());
    }
    auto o = open();  // the snapshot, then one more entry
    EXPECT_TRUE(o.recovery.snapshot_loaded);
    EXPECT_EQ(o.catalog->find_topic("grows")->partitions, 6U);
    EXPECT_EQ(o.catalog->committed_position("g", id, 4)->offset, 7U);
}

TEST_F(CatalogTest, StartupRemovesPartitionDirectoriesThatWereNeverJournaled) {
    std::uint64_t id = 0;
    {
        auto o = open();
        id = o.catalog->create_topic("t", 2, TopicConfig{}).value().id;
    }
    // What an addition of partitions leaves when it crashes after creating
    // its directories but before journaling: empty directories past the count.
    const auto topic_dir = root_ / "topics" / std::to_string(id);
    std::filesystem::create_directory(topic_dir / "2");
    std::filesystem::create_directory(topic_dir / "3");
    std::filesystem::create_directory(topic_dir / "not-a-partition");
    auto o = open();
    EXPECT_FALSE(std::filesystem::exists(topic_dir / "2"));
    EXPECT_FALSE(std::filesystem::exists(topic_dir / "3"));
    EXPECT_TRUE(std::filesystem::exists(topic_dir / "0"));
    EXPECT_TRUE(std::filesystem::exists(topic_dir / "1"));
    EXPECT_TRUE(std::filesystem::exists(topic_dir / "not-a-partition"))
        << "only directories named like partitions are judged";
    const auto noted = std::ranges::count_if(o.recovery.notes, [](const std::string& n) {
        return n.starts_with("removed orphaned partition directory");
    });
    EXPECT_EQ(noted, 2);
    // A later addition creates them afresh.
    ASSERT_TRUE(o.catalog->add_partitions("t", 4).ok());
    EXPECT_TRUE(std::filesystem::is_directory(topic_dir / "3"));
}

TEST_F(CatalogTest, ADeletingTopicCannotGrow) {
    auto o = open();
    ASSERT_TRUE(o.catalog->create_topic("doomed", 1, TopicConfig{}).ok());
    ASSERT_TRUE(o.catalog->begin_delete_topic("doomed").ok());
    EXPECT_EQ(o.catalog->add_partitions("doomed", 2).code(), ErrorCode::unknown_topic);
}

TEST_F(CatalogTest, TwoPhaseDeletion) {
    auto o = open();
    const auto topic = o.catalog->create_topic("doomed", 2, TopicConfig{}).value();
    ASSERT_TRUE(
        o.catalog->commit_offsets("g", std::vector<OffsetCommit>{{topic.id, 0, 5, 1, ""}}).ok());

    const auto deleting = o.catalog->begin_delete_topic("doomed");
    ASSERT_TRUE(deleting.ok());
    EXPECT_EQ(deleting->state, TopicState::deleting);
    EXPECT_FALSE(o.catalog->find_topic("doomed").has_value()) << "hidden from new work";
    EXPECT_EQ(o.catalog->find_topic(topic.id)->state, TopicState::deleting);
    EXPECT_EQ(o.catalog->begin_delete_topic("doomed").code(), ErrorCode::topic_being_deleted);
    EXPECT_EQ(o.catalog->create_topic("doomed", 1, TopicConfig{}).code(),
              ErrorCode::topic_being_deleted);
    EXPECT_EQ(
        o.catalog->commit_offsets("g", std::vector<OffsetCommit>{{topic.id, 0, 6, 1, ""}}).code(),
        ErrorCode::topic_deleted);

    ASSERT_TRUE(o.catalog->finish_delete_topic(topic.id).ok());
    EXPECT_FALSE(fs_.exists(o.dir->topic_dir(topic.id)).value());
    EXPECT_FALSE(o.catalog->find_topic(topic.id).has_value());
    EXPECT_FALSE(o.catalog->committed_position("g", topic.id, 0).has_value());

    const auto again = o.catalog->create_topic("doomed", 1, TopicConfig{});
    ASSERT_TRUE(again.ok());
    EXPECT_NE(again->id, topic.id) << "a recreated topic gets a new id";
}

TEST_F(CatalogTest, InterruptedDeletionIsResumedAtStartup) {
    std::uint64_t id = 0;
    {
        auto o = open();
        id = o.catalog->create_topic("doomed", 3, TopicConfig{}).value().id;
        ASSERT_TRUE(o.catalog->begin_delete_topic("doomed").ok());
        // Crash before the second phase.
    }
    auto o = open();
    EXPECT_FALSE(o.catalog->find_topic(id).has_value());
    EXPECT_FALSE(fs_.exists(o.dir->topic_dir(id)).value());
    ASSERT_FALSE(o.recovery.notes.empty());
    EXPECT_NE(o.recovery.notes.front().find("resumed deletion"), std::string::npos);
}

TEST_F(CatalogTest, OrphanedAndTrashedDirectoriesAreRemoved) {
    {
        auto o = open();
        ASSERT_TRUE(o.catalog->create_topic("kept", 1, TopicConfig{}).ok());
        // A creation that crashed before journaling, and a half-removed topic.
        ASSERT_TRUE(fs_.create_directory(o.dir->topic_dir(77)).ok());
        ASSERT_TRUE(fs_.create_directory(o.dir->partition_dir(77, 0)).ok());
        ASSERT_TRUE(fs_.create_directory(o.dir->trash_dir() / "5").ok());
    }
    auto o = open();
    EXPECT_FALSE(fs_.exists(o.dir->topic_dir(77)).value());
    EXPECT_FALSE(fs_.exists(o.dir->trash_dir() / "5").value());
    EXPECT_TRUE(fs_.exists(o.dir->topic_dir(1)).value());
    EXPECT_TRUE(o.catalog->find_topic("kept").has_value());
}

TEST_F(CatalogTest, CommittedPositionsPersistAcrossRestart) {
    std::uint64_t id = 0;
    {
        auto o = open();
        id = o.catalog->create_topic("t", 3, TopicConfig{}).value().id;
        ASSERT_TRUE(o.catalog
                        ->commit_offsets("g1", std::vector<OffsetCommit>{{id, 0, 10, 7, "meta"},
                                                                         {id, 2, 4, 7, ""}})
                        .ok());
        clock_.advance(std::chrono::seconds(1));
        ASSERT_TRUE(
            o.catalog->commit_offsets("g1", std::vector<OffsetCommit>{{id, 0, 15, 8, ""}}).ok());
        ASSERT_TRUE(
            o.catalog->commit_offsets("g2", std::vector<OffsetCommit>{{id, 1, 1, 1, ""}}).ok());
    }
    auto o = open();
    const auto p0 = o.catalog->committed_position("g1", id, 0);
    ASSERT_TRUE(p0.has_value());
    EXPECT_EQ(p0->offset, 15U);
    EXPECT_EQ(p0->generation, 8U);
    EXPECT_EQ(p0->metadata, "");
    EXPECT_EQ(o.catalog->committed_position("g1", id, 2)->offset, 4U);
    EXPECT_FALSE(o.catalog->committed_position("g1", id, 1).has_value());
    EXPECT_EQ(o.catalog->committed_positions("g1").size(), 2U);
    EXPECT_EQ(o.catalog->committed_positions("g2").size(), 1U);
    EXPECT_TRUE(o.catalog->committed_positions("g3").empty());
}

TEST_F(CatalogTest, CommitValidation) {
    auto o = open();
    const auto id = o.catalog->create_topic("t", 2, TopicConfig{}).value().id;
    EXPECT_EQ(
        o.catalog->commit_offsets("bad group", std::vector<OffsetCommit>{{id, 0, 1, 1, ""}}).code(),
        ErrorCode::invalid_argument);
    EXPECT_EQ(o.catalog->commit_offsets("g", {}).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(
        o.catalog->commit_offsets("g", std::vector<OffsetCommit>{{id + 9, 0, 1, 1, ""}}).code(),
        ErrorCode::unknown_topic);
    EXPECT_EQ(o.catalog->commit_offsets("g", std::vector<OffsetCommit>{{id, 2, 1, 1, ""}}).code(),
              ErrorCode::unknown_partition);
    EXPECT_EQ(
        o.catalog
            ->commit_offsets("g",
                             std::vector<OffsetCommit>{
                                 {id, 0, 1, 1, std::string(kMaxCommitMetadataBytes + 1, 'm')}})
            .code(),
        ErrorCode::invalid_argument);
    // A rejected multi-partition commit changes nothing.
    EXPECT_EQ(
        o.catalog
            ->commit_offsets("g", std::vector<OffsetCommit>{{id, 0, 1, 1, ""}, {id, 5, 1, 1, ""}})
            .code(),
        ErrorCode::unknown_partition);
    EXPECT_FALSE(o.catalog->committed_position("g", id, 0).has_value());
}

TEST_F(CatalogTest, SnapshotCompactsLogAndRestoresSameState) {
    options_.snapshot_after_bytes = 4096;
    options_.metadata_segment_bytes = 2048;
    CatalogState before;
    {
        auto o = open();
        const auto id = o.catalog->create_topic("t", 8, TopicConfig{}).value().id;
        for (std::uint64_t i = 0; i < 300; ++i) {
            const auto p = static_cast<std::uint32_t>(i % 8);
            ASSERT_TRUE(o.catalog
                            ->commit_offsets("group-" + std::to_string(i % 3),
                                             std::vector<OffsetCommit>{{id, p, i, 1, ""}})
                            .ok());
        }
        before = o.catalog->state_copy();
        EXPECT_TRUE(fs_.exists(o.dir->snapshot_path()).value());
    }
    auto o = open();
    EXPECT_TRUE(o.recovery.snapshot_loaded);
    EXPECT_GT(o.recovery.snapshot_offset, 0U);
    EXPECT_LT(o.recovery.entries_replayed, 300U) << "most entries come from the snapshot";
    CatalogState after = o.catalog->state_copy();
    EXPECT_EQ(after.incarnation, before.incarnation + 1);
    after.incarnation = before.incarnation;
    EXPECT_EQ(after, before);

    // The metadata log was compacted: its first segment is no longer offset 0.
    const auto names = fs_.list_directory(o.dir->metadata_log_dir()).value();
    ASSERT_FALSE(names.empty());
    EXPECT_NE(names.front(), storage::segment_file_name(0));
}

TEST_F(CatalogTest, ExplicitSnapshotThenRestart) {
    {
        auto o = open();
        ASSERT_TRUE(o.catalog->create_topic("a", 1, TopicConfig{}).ok());
        ASSERT_TRUE(o.catalog->snapshot().ok());
        ASSERT_TRUE(o.catalog->create_topic("b", 1, TopicConfig{}).ok());
    }
    auto o = open();
    EXPECT_TRUE(o.recovery.snapshot_loaded);
    EXPECT_TRUE(o.catalog->find_topic("a").has_value());
    EXPECT_TRUE(o.catalog->find_topic("b").has_value());
}

TEST_F(CatalogTest, DamagedSnapshotPreventsStartup) {
    {
        auto o = open();
        ASSERT_TRUE(o.catalog->create_topic("a", 1, TopicConfig{}).ok());
        ASSERT_TRUE(o.catalog->snapshot().ok());
    }
    {
        auto f = fs_.open(root_ / "meta" / "snapshot", io::OpenMode::read_write).value();
        ASSERT_TRUE(f->write_at(f->size().value() - 1, as_bytes("#")).ok());
    }
    std::unique_ptr<DataDirectory> dir;
    const auto cat = try_open(dir);
    ASSERT_FALSE(cat.ok());
    EXPECT_EQ(cat.code(), ErrorCode::corrupt_data);
    EXPECT_NE(cat.error().message().find("snapshot cannot be used"), std::string::npos);
}

TEST_F(CatalogTest, MidLogCorruptionPreventsStartup) {
    {
        auto o = open();
        for (int i = 0; i < 5; ++i) {
            ASSERT_TRUE(o.catalog->create_topic("t" + std::to_string(i), 1, TopicConfig{}).ok());
        }
    }
    {
        auto f = fs_.open(root_ / "meta" / "log" / storage::segment_file_name(0),
                          io::OpenMode::read_write)
                     .value();
        ASSERT_TRUE(f->write_at(200, as_bytes("####")).ok());
    }
    std::unique_ptr<DataDirectory> dir;
    const auto cat = try_open(dir);
    ASSERT_FALSE(cat.ok());
    EXPECT_EQ(cat.code(), ErrorCode::corrupt_data);
    EXPECT_NE(cat.error().message().find("metadata log is damaged"), std::string::npos);
}

}  // namespace
}  // namespace rivet::catalog

namespace rivet::catalog {
namespace {

// Group commit under concurrency: committers and topic mutations interleave;
// every call must finish (a lost wake-up would hang this test until its
// timeout), every acknowledged commit must be in the state, and a restart
// must reproduce it.
TEST(CatalogGroupCommit, ConcurrentCommitsAndTopicMutationsAllComplete) {
    io::FileSystem& fs = io::posix_file_system();
    test::TempDir tmp;
    test::ManualClock clock;
    CatalogState before;
    {
        auto dir =
            DataDirectory::open(fs, tmp / "data", DataDirectoryMode::create_if_missing).value();
        CatalogRecovery rec;
        auto cat =
            Catalog::open(*dir, clock, CatalogOptions{.snapshot_after_bytes = 8192}, rec).value();
        const auto topic = cat->create_topic("t", 16, TopicConfig{}).value();
        std::atomic<int> failures{0};
        std::vector<std::thread> threads;
        for (int t = 0; t < 8; ++t) {
            threads.emplace_back([&, t] {
                for (std::uint64_t i = 1; i <= 50; ++i) {
                    const std::vector<OffsetCommit> c{
                        {topic.id, static_cast<std::uint32_t>(t), i * 10, 1, ""}};
                    if (!cat->commit_offsets("g" + std::to_string(t), c).ok()) {
                        ++failures;
                    }
                }
            });
        }
        threads.emplace_back([&] {
            for (int i = 0; i < 10; ++i) {
                if (!cat->create_topic("extra-" + std::to_string(i), 1, TopicConfig{}).ok()) {
                    ++failures;
                }
            }
        });
        for (auto& th : threads) {
            th.join();
        }
        EXPECT_EQ(failures.load(), 0);
        for (int t = 0; t < 8; ++t) {
            EXPECT_EQ(cat->committed_position("g" + std::to_string(t), topic.id,
                                              static_cast<std::uint32_t>(t))
                          ->offset,
                      500U);
        }
        EXPECT_EQ(cat->list_topics().size(), 11U);
        before = cat->state_copy();
    }
    auto dir = DataDirectory::open(fs, tmp / "data", DataDirectoryMode::open_existing).value();
    CatalogRecovery rec;
    auto cat = Catalog::open(*dir, clock, CatalogOptions{}, rec).value();
    CatalogState after = cat->state_copy();
    after.incarnation = before.incarnation;
    EXPECT_EQ(after, before);
}

}  // namespace
}  // namespace rivet::catalog
