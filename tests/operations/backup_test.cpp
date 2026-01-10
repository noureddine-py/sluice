#include "operations/backup.hpp"

#include <algorithm>
#include <format>
#include <fstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "catalog/data_directory.hpp"
#include "operations/catalog_reader.hpp"
#include "operations/fixture.hpp"
#include "operations/verify.hpp"
#include "record/batch_format.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/temp_dir.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using ::testing::HasSubstr;

class BackupTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";
    fs::path backup_ = tmp_ / "backup";
    fs::path target_ = tmp_ / "restored";

    void SetUp() override { test::copy_template(root_); }

    BackupOutcome backup() {
        auto outcome = backup_data_directory(fs_, root_, backup_, system_clock());
        EXPECT_TRUE(outcome.ok()) << outcome.error().to_string();
        return outcome.ok() ? std::move(outcome).value() : BackupOutcome{};
    }

    std::uint64_t topic_id(const std::string& name) {
        std::vector<Finding> ignored;
        return read_catalog(fs_, root_, ignored).value().state.find_topic(name)->id;
    }

    static const Finding* find(const std::vector<Finding>& findings, std::string_view path) {
        for (const Finding& f : findings) {
            if (f.path == path) {
                return &f;
            }
        }
        return nullptr;
    }
};

TEST_F(BackupTest, RestoreReproducesTheLogicalState) {
    const test::LogicalState before = test::read_logical_state(root_);
    ASSERT_EQ(before.topics.size(), 4U);
    ASSERT_EQ(before.partitions.size(), 5U);
    ASSERT_GT((before.partitions.at({"logs", 0}).log_start_offset), 0U);
    ASSERT_EQ(before.topics.at("events").config.durability, storage::Durability::os_buffered);
    ASSERT_FALSE(before.positions.empty());

    const BackupOutcome outcome = backup();
    ASSERT_TRUE(outcome.completed);
    const Manifest& m = outcome.manifest;
    EXPECT_EQ(m.topics.size(), 4U);
    EXPECT_EQ(m.partitions.size(), 5U);
    EXPECT_TRUE(m.snapshot_applied_offset.has_value());
    EXPECT_GT(m.metadata_log_start, 0U);
    EXPECT_FALSE(fs::exists(backup_ / "LOCK"));

    const auto check = verify_backup(fs_, backup_).value();
    EXPECT_TRUE(check.ok());
    EXPECT_TRUE(check.findings.empty());
    EXPECT_EQ(check.files_checked, m.files.size());

    const auto restored = restore_backup(fs_, backup_, target_);
    ASSERT_TRUE(restored.ok()) << restored.error().to_string();
    ASSERT_TRUE(restored->completed);
    EXPECT_TRUE(verify_data_directory(fs_, target_, {}).value().clean());

    ASSERT_FALSE(before.partitions.at({"zipped", 0}).batches.empty());
    const auto first = record::decode_batch_header(before.partitions.at({"zipped", 0}).batches,
                                                   record::BatchLimits::kMaxBatchBytesCap,
                                                   ErrorCode::corrupt_data);
    ASSERT_TRUE(first.ok());
    EXPECT_EQ(first->compression(), record::Compression::zstd) << "compressed batches are covered";

    const test::LogicalState after = test::read_logical_state(target_);
    EXPECT_EQ(after.topics, before.topics);
    EXPECT_EQ(after.partitions, before.partitions) << "records are byte-identical";
    EXPECT_EQ(after.positions, before.positions);
}

TEST_F(BackupTest, BackupModifiesNothingInTheSource) {
    const auto before = test::snapshot_tree(root_);
    ASSERT_TRUE(backup().completed);
    EXPECT_EQ(test::snapshot_tree(root_), before);
}

TEST_F(BackupTest, ATornTailIsLeftOutOfTheBackup) {
    const fs::path active =
        test::segment_files(test::partition_dir(root_, topic_id("orders"), 0)).back();
    const auto size = fs::file_size(active);
    std::ofstream(active, std::ios::binary | std::ios::app) << "torn tail";
    ASSERT_TRUE(backup().completed);
    EXPECT_EQ(fs::file_size(backup_ / fs::relative(active, root_)), size);
    ASSERT_TRUE(restore_backup(fs_, backup_, target_).value().completed);
    EXPECT_TRUE(verify_data_directory(fs_, target_, {}).value().clean());
}

TEST_F(BackupTest, BackupRefusesADamagedSourceAndAnExistingDestination) {
    const fs::path dir = test::partition_dir(root_, topic_id("orders"), 0);
    const fs::path sealed = test::segment_files(dir)[0];
    {
        std::fstream f(sealed, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(32 + 70);
        f.put('\x7F');
    }
    const BackupOutcome refused = backup();
    EXPECT_FALSE(refused.completed);
    ASSERT_NE(find(refused.findings, fs::relative(sealed, root_).generic_string()), nullptr);
    EXPECT_FALSE(fs::exists(backup_)) << "nothing is written for a refused backup";

    fs::create_directory(backup_);
    test::TempDir clean("rivet-ops");
    test::copy_template(clean / "data");
    EXPECT_EQ(backup_data_directory(fs_, clean / "data", backup_, system_clock()).code(),
              ErrorCode::already_exists);
}

TEST_F(BackupTest, ADamagedBackupFileIsNamedAndNotRestored) {
    const BackupOutcome outcome = backup();
    ASSERT_TRUE(outcome.completed);
    const auto segment =
        std::find_if(outcome.manifest.files.begin(), outcome.manifest.files.end(),
                     [](const ManifestFile& f) { return f.path.starts_with("topics/"); });
    ASSERT_NE(segment, outcome.manifest.files.end());
    const std::string victim = segment->path;
    {
        std::fstream f(backup_ / victim, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(40);
        f.put('\x01');
    }
    const auto check = verify_backup(fs_, backup_).value();
    EXPECT_FALSE(check.ok());
    const Finding* f = find(check.findings, victim);
    ASSERT_NE(f, nullptr);
    EXPECT_THAT(f->message, HasSubstr("SHA-256 does not match"));

    const auto restored = restore_backup(fs_, backup_, target_).value();
    EXPECT_FALSE(restored.completed);
    EXPECT_NE(find(restored.check.findings, victim), nullptr);
    EXPECT_FALSE(fs::exists(target_));
}

TEST_F(BackupTest, ATruncatedOrMissingManifestIsDetected) {
    ASSERT_TRUE(backup().completed);
    const fs::path manifest = backup_ / std::string(kManifestName);
    const auto size = fs::file_size(manifest);
    fs::resize_file(manifest, size - 40);
    auto check = verify_backup(fs_, backup_).value();
    EXPECT_FALSE(check.ok());
    ASSERT_NE(find(check.findings, "MANIFEST"), nullptr);
    EXPECT_THAT(find(check.findings, "MANIFEST")->message, HasSubstr("truncated"));
    EXPECT_FALSE(restore_backup(fs_, backup_, target_).value().completed);
    EXPECT_FALSE(fs::exists(target_));

    fs::remove(manifest);
    check = verify_backup(fs_, backup_).value();
    ASSERT_NE(find(check.findings, "MANIFEST"), nullptr);
    EXPECT_THAT(find(check.findings, "MANIFEST")->message, HasSubstr("incomplete"));
}

TEST_F(BackupTest, AnEditedManifestIsDetected) {
    ASSERT_TRUE(backup().completed);
    const fs::path manifest = backup_ / std::string(kManifestName);
    std::string text;
    {
        std::ifstream in(manifest);
        text.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    const auto at = text.find("topic ");
    ASSERT_NE(at, std::string::npos);
    text.replace(at, 7, "topic 9");
    std::ofstream(manifest, std::ios::trunc) << text;
    const auto check = verify_backup(fs_, backup_).value();
    ASSERT_NE(find(check.findings, "MANIFEST"), nullptr);
    EXPECT_THAT(find(check.findings, "MANIFEST")->message, HasSubstr("digest mismatch"));
}

TEST_F(BackupTest, RestoreRefusesAnExistingTarget) {
    ASSERT_TRUE(backup().completed);
    fs::create_directory(target_);
    EXPECT_EQ(restore_backup(fs_, backup_, target_).code(), ErrorCode::already_exists);
    std::ofstream(target_ / "keep") << "x";
    EXPECT_EQ(restore_backup(fs_, backup_, target_).code(), ErrorCode::already_exists);
    EXPECT_EQ(test::snapshot_tree(target_).size(), 1U) << "the target is untouched";
}

// A crash at any point of a restore leaves nothing rivetd would open, except
// a complete restore.
TEST_F(BackupTest, AnInterruptedRestoreNeverLeavesAnOpenableDataDirectory) {
    ASSERT_TRUE(backup().completed);
    const auto expected = test::snapshot_tree(backup_);
    std::uint64_t total = 0;
    {
        test::TempDir probe("rivet-ops");
        test::FaultInjectionFileSystem counter(fs_);
        ASSERT_TRUE(restore_backup(counter, backup_, probe / "restored").value().completed);
        total = counter.mutating_count();
    }
    ASSERT_GT(total, 20U);
    RecordProperty("mutations", std::to_string(total));

    std::uint64_t complete = 0;
    for (std::uint64_t n = 0; n <= total; ++n) {
        SCOPED_TRACE(std::format("crash after {} of {} restore mutations", n, total));
        test::TempDir parent("rivet-ops");
        const fs::path target = parent / "restored";
        {
            test::FaultInjectionFileSystem faulty(fs_);
            faulty.crash_after(n);
            (void)restore_backup(faulty, backup_, target);
        }
        for (const auto& entry : fs::directory_iterator(parent.path())) {
            const fs::path& dir = entry.path();
            auto opened =
                catalog::DataDirectory::open(fs_, dir, catalog::DataDirectoryMode::open_existing);
            if (!opened.ok()) {
                // Nor may rivetd adopt a partly restored target when allowed to
                // initialise a new directory.
                if (dir == target) {
                    EXPECT_FALSE(catalog::DataDirectory::open(
                                     fs_, dir, catalog::DataDirectoryMode::create_if_missing)
                                     .ok())
                        << "a partly restored target was adopted";
                }
                continue;
            }
            opened.value().reset();
            ASSERT_EQ(dir, target) << dir << " opens as a data directory";
            // It opens, so it must be complete: every backed-up file, intact.
            auto restored = test::snapshot_tree(target);
            for (const auto& [path, content] : expected) {
                if (path == kManifestName) {
                    continue;
                }
                ASSERT_TRUE(restored.contains(path)) << path << " missing from a target that opens";
                EXPECT_EQ(restored.at(path), content) << path;
            }
            ++complete;
        }
        if (HasFailure()) {
            break;
        }
    }
    EXPECT_GE(complete, 1U) << "the full restore opens";
}

}  // namespace
}  // namespace rivet::operations
