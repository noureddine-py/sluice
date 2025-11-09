// Fault and crash campaigns over the catalog (docs/contracts/metadata.md,
// "Topic lifecycle persistence points" and "Recovery"). Every campaign runs the
// real Catalog over the real metadata log, then restarts on the real file
// system and checks what the catalog promised:
//
// * a topic whose creation returned ok exists, with all its partition
//   directories, unless its deletion began; one whose creation failed is
//   either wholly present or wholly absent;
// * a deletion that returned ok (either phase) stays deleted, and no topic is
//   left half-deleted after startup;
// * no topic directory exists that the catalog does not know, and trash/ is
//   empty;
// * a committed position is the last one whose commit returned ok, or a later
//   one whose outcome was unknown;
// * snapshots and log compaction never lose any of the above.

#include <algorithm>
#include <format>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "catalog/catalog.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::catalog {
namespace {

namespace fs = std::filesystem;
using test::FaultInjectionFileSystem;
using test::FsOp;
using ::testing::IsEmpty;

struct CommitAttempt {
    std::uint64_t offset;
    bool ok;
};

// What each mutation of the workload returned.
struct CatalogModel {
    struct Create {
        std::string name;
        std::uint64_t id;
        std::uint32_t partitions;
        bool ok;
    };
    std::vector<Create> creates;
    std::map<std::uint64_t, bool> delete_begun;  // topic id -> some attempt returned ok
    std::set<std::uint64_t> delete_finished;     // finish_delete_topic returned ok
    std::map<PositionKey, std::vector<CommitAttempt>> commits;
    std::optional<std::uint64_t> incarnation;  // of the catalog the workload ran against

    [[nodiscard]] std::uint64_t id_of(std::string_view name) const {
        for (auto it = creates.rbegin(); it != creates.rend(); ++it) {
            if (it->name == name) {
                return it->id;
            }
        }
        ADD_FAILURE() << "no create attempt for " << name;
        return 0;
    }
};

class CatalogWorkload {
  public:
    CatalogWorkload(Catalog& catalog, CatalogModel& model) : catalog_(catalog), model_(model) {}

    void create(const std::string& name, std::uint32_t partitions) {
        const std::uint64_t id = catalog_.state_copy().next_topic_id;
        const auto created = catalog_.create_topic(name, partitions, TopicConfig{});
        model_.creates.push_back({name, id, partitions, created.ok()});
        if (created.ok()) {
            EXPECT_EQ(created->id, id);
        }
    }

    void commit(const std::string& group,
                const std::vector<std::tuple<std::string, std::uint32_t, std::uint64_t>>& at) {
        std::vector<OffsetCommit> commits;
        commits.reserve(at.size());
        for (const auto& [topic, partition, offset] : at) {
            commits.push_back({.topic_id = model_.id_of(topic),
                               .partition = partition,
                               .offset = offset,
                               .generation = 1,
                               .metadata = "m"});
        }
        const bool ok = catalog_.commit_offsets(group, commits).ok();
        for (const OffsetCommit& c : commits) {
            model_.commits[PositionKey{group, c.topic_id, c.partition}].push_back({c.offset, ok});
        }
    }

    void begin_delete(const std::string& name) {
        const std::uint64_t id = model_.id_of(name);
        const bool ok = catalog_.begin_delete_topic(name).ok();
        model_.delete_begun[id] = model_.delete_begun[id] || ok;
    }

    void finish_delete(const std::string& name) {
        const std::uint64_t id = model_.id_of(name);
        if (catalog_.finish_delete_topic(id).ok()) {
            model_.delete_finished.insert(id);
        }
    }

    void run() {
        create("alpha", 2);
        commit("g1", {{"alpha", 0, 5}});
        create("beta", 1);
        commit("g1", {{"alpha", 1, 7}, {"beta", 0, 2}});
        commit("g2", {{"beta", 0, 3}});
        (void)catalog_.snapshot();
        begin_delete("alpha");
        finish_delete("alpha");
        commit("g1", {{"beta", 0, 4}});
        create("gamma", 3);
        // Enough entries to roll the metadata log and trigger automatic
        // snapshots with compaction (see kOptions).
        for (std::uint64_t i = 0; i < 12; ++i) {
            commit("g2", {{"beta", 0, 10 + i}, {"gamma", static_cast<std::uint32_t>(i % 3), i}});
        }
        create("alpha", 1);  // a new topic with a new id
        TopicConfig longer;
        longer.retention_ms = 3'600'000;
        (void)catalog_.update_topic_config("beta", longer);
        begin_delete("gamma");  // left for startup to finish
    }

  private:
    Catalog& catalog_;
    CatalogModel& model_;
};

const CatalogOptions kOptions{.snapshot_after_bytes = 1500, .metadata_segment_bytes = 1024};

class CatalogFaultTest : public ::testing::Test {
  protected:
    io::FileSystem& real_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-recovery"};
    fs::path root_ = tmp_ / "data";
    test::ManualClock clock_;

    void SetUp() override {
        // Initialise the data directory once without faults; interrupted
        // initialisation is DataDirectoryCrashTest's subject.
        ASSERT_TRUE(DataDirectory::open(real_, root_, DataDirectoryMode::create_if_missing).ok());
    }

    // Opens the data directory and catalog through `fs` and runs the
    // workload until it ends (operations after a crash simply fail).
    void run_workload(io::FileSystem& fs, const fs::path& root, CatalogModel& model) {
        auto dir = DataDirectory::open(fs, root, DataDirectoryMode::open_existing);
        if (!dir.ok()) {
            return;
        }
        CatalogRecovery recovery;
        auto catalog = Catalog::open(**dir, clock_, kOptions, recovery);
        if (!catalog.ok()) {
            return;
        }
        model.incarnation = (*catalog)->incarnation();
        CatalogWorkload(**catalog, model).run();
    }

    // Restarts on the real file system and checks every promise in `model`.
    void verify_restart(const fs::path& root, const CatalogModel& model) {
        auto dir = DataDirectory::open(real_, root, DataDirectoryMode::open_existing);
        ASSERT_TRUE(dir.ok()) << dir.error().to_string();
        CatalogRecovery recovery;
        auto opened = Catalog::open(**dir, clock_, kOptions, recovery);
        ASSERT_TRUE(opened.ok()) << "startup after a crash must succeed: "
                                 << opened.error().to_string();
        const Catalog& catalog = **opened;
        EXPECT_FALSE(catalog.failed());
        if (model.incarnation) {
            EXPECT_GT(catalog.incarnation(), *model.incarnation);
        }

        // A failed creation does not consume its id, so several attempts can
        // share one; a present topic must match one of the attempts for its id.
        std::set<std::uint64_t> known;
        for (const TopicInfo& t : catalog.list_topics()) {
            EXPECT_EQ(t.state, TopicState::active) << "startup finishes every deletion";
            known.insert(t.id);
            const bool attempted = std::any_of(
                model.creates.begin(), model.creates.end(), [&](const CatalogModel::Create& c) {
                    return c.id == t.id && c.name == t.name && c.partitions == t.partitions;
                });
            EXPECT_TRUE(attempted)
                << "topic '" << t.name << "' id " << t.id << " does not match any creation";
            for (std::uint32_t p = 0; p < t.partitions; ++p) {
                EXPECT_TRUE(real_.exists((*dir)->partition_dir(t.id, p)).value())
                    << "topic " << t.id << " partition " << p << " directory missing";
            }
        }
        for (const CatalogModel::Create& c : model.creates) {
            SCOPED_TRACE(std::format("topic '{}' id {}", c.name, c.id));
            const auto topic = catalog.find_topic(c.id);
            const auto begun = model.delete_begun.find(c.id);
            const bool deletion_acked = (begun != model.delete_begun.end() && begun->second)
                                        || model.delete_finished.contains(c.id);
            const bool deletion_tried = begun != model.delete_begun.end();
            if (c.ok && deletion_acked) {
                EXPECT_FALSE(topic.has_value()) << "an acknowledged deletion was undone";
            } else if (c.ok && !deletion_tried) {
                ASSERT_TRUE(topic.has_value()) << "an acknowledged creation was lost";
                EXPECT_EQ(topic->name, c.name);
            }
            if (!topic) {
                EXPECT_FALSE(real_.exists((*dir)->topic_dir(c.id)).value())
                    << "orphaned topic directory";
            }
        }
        for (const std::string& name : real_.list_directory((*dir)->topics_dir()).value()) {
            const auto id = std::stoull(name);
            EXPECT_TRUE(known.contains(id)) << "topics/" << name << " is unknown to the catalog";
        }
        EXPECT_THAT(real_.list_directory((*dir)->trash_dir()).value(), IsEmpty());

        for (const auto& [key, attempts] : model.commits) {
            SCOPED_TRACE(std::format("position {}/{}/{}", key.group, key.topic_id, key.partition));
            const auto position =
                catalog.committed_position(key.group, key.topic_id, key.partition);
            if (!known.contains(key.topic_id)) {
                EXPECT_FALSE(position.has_value()) << "positions are dropped with their topic";
                continue;
            }
            std::size_t first_allowed = 0;
            bool any_ok = false;
            for (std::size_t i = 0; i < attempts.size(); ++i) {
                if (attempts[i].ok) {
                    first_allowed = i;
                    any_ok = true;
                }
            }
            if (!position) {
                EXPECT_FALSE(any_ok) << "an acknowledged commit was lost";
                continue;
            }
            bool allowed = false;
            for (std::size_t i = first_allowed; i < attempts.size(); ++i) {
                allowed = allowed || attempts[i].offset == position->offset;
            }
            EXPECT_TRUE(allowed) << "position " << position->offset
                                 << " is neither the last acknowledged commit nor a later one";
        }
        for (const char* group : {"g1", "g2"}) {
            for (const auto& [key, position] : catalog.committed_positions(group)) {
                EXPECT_TRUE(model.commits.contains(key))
                    << "position for " << key.group << "/" << key.topic_id << "/" << key.partition
                    << " was never committed";
            }
        }
    }
};

TEST_F(CatalogFaultTest, EveryPromiseSurvivesACrashAfterEveryMutation) {
    std::uint64_t total = 0;
    {
        test::TempDir probe("rivet-recovery");
        ASSERT_TRUE(
            DataDirectory::open(real_, probe / "data", DataDirectoryMode::create_if_missing).ok());
        FaultInjectionFileSystem counter(real_);
        CatalogModel model;
        run_workload(counter, probe / "data", model);
        total = counter.mutating_count();
        ASSERT_EQ(model.creates.size(), 4U);
        for (const auto& c : model.creates) {
            ASSERT_TRUE(c.ok) << c.name << " fails without faults";
        }
        verify_restart(probe / "data", model);
        // Snapshots compacted the metadata log during the clean run.
        const auto log = real_.list_directory(probe / "data" / "meta" / "log").value();
        ASSERT_FALSE(log.empty());
        EXPECT_NE(log.front(), storage::segment_file_name(0)) << "the workload never compacted";
        RecordProperty("mutations", std::to_string(total));
    }
    ASSERT_FALSE(HasFailure());

    for (std::uint64_t n = 0; n <= total; ++n) {
        SCOPED_TRACE(std::format("crash after {} of {} mutations", n, total));
        test::TempDir run("rivet-recovery");
        ASSERT_TRUE(
            DataDirectory::open(real_, run / "data", DataDirectoryMode::create_if_missing).ok());
        FaultInjectionFileSystem faulty(real_);
        faulty.crash_after(n);
        CatalogModel model;
        run_workload(faulty, run / "data", model);
        EXPECT_EQ(faulty.crashed(), n < total);
        verify_restart(run / "data", model);
        if (HasFailure()) {
            break;
        }
    }
}

// Startup resumes deletions, removes orphans, compacts nothing but journals
// server_started; a crash in the middle of that must be recoverable too.
TEST_F(CatalogFaultTest, StartupInterruptedByASecondCrashStillRecovers) {
    std::uint64_t total = 0;
    {
        test::TempDir probe("rivet-recovery");
        ASSERT_TRUE(
            DataDirectory::open(real_, probe / "data", DataDirectoryMode::create_if_missing).ok());
        FaultInjectionFileSystem counter(real_);
        CatalogModel model;
        run_workload(counter, probe / "data", model);
        total = counter.mutating_count();
    }
    std::uint64_t startups_crashed = 0;
    for (std::uint64_t n = 0; n <= total; n += 3) {
        test::TempDir crashed("rivet-recovery");
        ASSERT_TRUE(
            DataDirectory::open(real_, crashed / "data", DataDirectoryMode::create_if_missing)
                .ok());
        CatalogModel model;
        {
            FaultInjectionFileSystem first(real_);
            first.crash_after(n);
            run_workload(first, crashed / "data", model);
        }
        std::uint64_t startup_mutations = 0;
        {
            test::TempDir probe("rivet-recovery");
            fs::copy(crashed.path(), probe.path(), fs::copy_options::recursive);
            FaultInjectionFileSystem counter(real_);
            auto dir =
                DataDirectory::open(counter, probe / "data", DataDirectoryMode::open_existing);
            ASSERT_TRUE(dir.ok());
            CatalogRecovery recovery;
            ASSERT_TRUE(Catalog::open(**dir, clock_, kOptions, recovery).ok());
            startup_mutations = counter.mutating_count();
        }
        for (std::uint64_t m = 0; m < startup_mutations; ++m) {
            SCOPED_TRACE(std::format("crash after {} mutations, then after {} of {} at startup", n,
                                     m, startup_mutations));
            test::TempDir run("rivet-recovery");
            fs::copy(crashed.path(), run.path(), fs::copy_options::recursive);
            {
                FaultInjectionFileSystem second(real_);
                second.crash_after(m);
                auto dir =
                    DataDirectory::open(second, run / "data", DataDirectoryMode::open_existing);
                if (dir.ok()) {
                    CatalogRecovery recovery;
                    (void)Catalog::open(**dir, clock_, kOptions, recovery);
                }
                EXPECT_TRUE(second.crashed());
            }
            ++startups_crashed;
            verify_restart(run / "data", model);
            if (HasFailure()) {
                return;
            }
        }
    }
    RecordProperty("startups_crashed", std::to_string(startups_crashed));
    EXPECT_GT(startups_crashed, 0U);
}

class CatalogMetadataFaultTest : public CatalogFaultTest {
  protected:
    std::unique_ptr<DataDirectory> dir_;
    std::unique_ptr<Catalog> catalog_;

    void open(io::FileSystem& fs) {
        catalog_.reset();
        dir_.reset();
        auto dir = DataDirectory::open(fs, root_, DataDirectoryMode::open_existing);
        ASSERT_TRUE(dir.ok()) << dir.error().to_string();
        dir_ = std::move(dir).value();
        CatalogRecovery recovery;
        auto catalog = Catalog::open(*dir_, clock_, kOptions, recovery);
        ASSERT_TRUE(catalog.ok()) << catalog.error().to_string();
        catalog_ = std::move(catalog).value();
    }
};

TEST_F(CatalogMetadataFaultTest, FailedMetadataSyncMakesTheCatalogUnavailable) {
    FaultInjectionFileSystem faulty(real_);
    open(faulty);
    const auto kept = catalog_->create_topic("kept", 1, TopicConfig{});
    ASSERT_TRUE(kept.ok());

    const auto rule = faulty.add_rule({.op = FsOp::sync_data, .path_contains = "meta"});
    const std::uint64_t syncs_before = faulty.count(FsOp::sync_data);
    const auto doomed = catalog_->create_topic("doomed", 2, TopicConfig{});
    EXPECT_EQ(doomed.code(), ErrorCode::unavailable) << doomed.error().to_string();
    EXPECT_EQ(faulty.times_fired(rule), 1U);
    EXPECT_TRUE(catalog_->failed());
    EXPECT_FALSE(catalog_->find_topic("doomed").has_value())
        << "the state is changed only after the entry is durable";

    // Every later mutation is refused without touching the metadata log.
    EXPECT_EQ(catalog_->create_topic("later", 1, TopicConfig{}).code(), ErrorCode::unavailable);
    EXPECT_EQ(
        catalog_->commit_offsets("g", std::vector<OffsetCommit>{{kept->id, 0, 1, 1, ""}}).code(),
        ErrorCode::unavailable);
    EXPECT_EQ(catalog_->update_topic_config("kept", TopicConfig{}).code(), ErrorCode::unavailable);
    EXPECT_EQ(catalog_->begin_delete_topic("kept").code(), ErrorCode::unavailable);
    EXPECT_EQ(catalog_->snapshot().code(), ErrorCode::unavailable);
    EXPECT_EQ(faulty.count(FsOp::sync_data), syncs_before + 1)
        << "the failed sync is never retried";
    EXPECT_TRUE(catalog_->find_topic("kept").has_value()) << "reads keep working";

    open(real_);
    EXPECT_FALSE(catalog_->failed());
    EXPECT_TRUE(catalog_->find_topic("kept").has_value());
    // "doomed" reached the page cache: its outcome was unknown, and if it is
    // present it is complete.
    if (const auto t = catalog_->find_topic("doomed")) {
        EXPECT_TRUE(real_.exists(dir_->partition_dir(t->id, 1)).value());
    }
    EXPECT_FALSE(catalog_->find_topic("later").has_value());
}

TEST_F(CatalogMetadataFaultTest, CleanNoSpaceOnTheJournalLeavesTheCatalogWritable) {
    FaultInjectionFileSystem faulty(real_);
    open(faulty);
    faulty.set_space_budget(40);  // part of the entry's batch, then ENOSPC
    const auto full = catalog_->create_topic("t", 2, TopicConfig{});
    EXPECT_EQ(full.code(), ErrorCode::no_space) << full.error().to_string();
    EXPECT_FALSE(catalog_->failed()) << "the partial write was undone";
    EXPECT_FALSE(catalog_->find_topic("t").has_value());

    faulty.clear_space_budget();
    const auto created = catalog_->create_topic("t", 2, TopicConfig{});
    ASSERT_TRUE(created.ok()) << created.error().to_string();

    open(real_);
    const auto topic = catalog_->find_topic("t");
    ASSERT_TRUE(topic.has_value());
    EXPECT_EQ(topic.value_or(TopicInfo{}).id, created.value().id);
    EXPECT_EQ(catalog_->list_topics().size(), 1U);
}

TEST_F(CatalogMetadataFaultTest, FailedSnapshotLosesNoEntry) {
    FaultInjectionFileSystem faulty(real_);
    open(faulty);
    const auto t = catalog_->create_topic("t", 1, TopicConfig{}).value();
    ASSERT_TRUE(catalog_->commit_offsets("g", std::vector<OffsetCommit>{{t.id, 0, 1, 1, ""}}).ok());
    faulty.add_rule({.op = FsOp::rename, .path_contains = "snapshot"});
    EXPECT_FALSE(catalog_->snapshot().ok());
    EXPECT_FALSE(catalog_->failed()) << "a snapshot is an optimisation, not a commit point";
    ASSERT_TRUE(catalog_->commit_offsets("g", std::vector<OffsetCommit>{{t.id, 0, 2, 1, ""}}).ok());

    open(real_);
    const auto position = catalog_->committed_position("g", t.id, 0);
    ASSERT_TRUE(position.has_value());
    EXPECT_EQ(position.value_or(CommittedPosition{}).offset, 2U);
}

}  // namespace
}  // namespace rivet::catalog
