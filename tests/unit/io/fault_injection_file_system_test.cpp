#include "support/fault_injection_file_system.hpp"

#include <atomic>
#include <latch>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "io/file_system.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using io::OpenMode;

constexpr std::uint64_t kMaxTestFile = 1 << 20;

template <typename T>
bool is_injected(const Result<T>& result, std::string_view kind = "injected fault") {
    return !result.ok() && result.error().message().find(kind) != std::string::npos;
}

class FaultInjectionFileSystemTest : public ::testing::Test {
  protected:
    // Reads through the real file system: what a restarted process would see.
    std::string on_disk(const fs::path& path) {
        auto bytes = io::read_file(real_, path, kMaxTestFile);
        EXPECT_TRUE(bytes.ok()) << path << ": " << bytes.error().to_string();
        return bytes.ok() ? rivet::to_string(*bytes) : std::string{};
    }

    bool exists_on_disk(const fs::path& path) { return real_.exists(path).value(); }

    void put(const fs::path& path, std::string_view text) {
        ASSERT_TRUE(io::write_file_atomically(real_, path, as_bytes(text)).ok());
    }

    io::FileSystem& real_ = io::posix_file_system();
    TempDir dir_;
    FaultInjectionFileSystem fs_{real_};
};

TEST_F(FaultInjectionFileSystemTest, ForwardsEveryOperationAndCountsIt) {
    const auto sub = dir_ / "sub";
    ASSERT_TRUE(fs_.create_directory(sub).ok());
    auto file = fs_.open(sub / "a", OpenMode::create_exclusive).value();
    ASSERT_TRUE(file->write_at(0, as_bytes("hello ")).ok());
    ASSERT_TRUE(file->write_at(6, as_bytes("world!")).ok());
    ASSERT_TRUE(file->sync_data().ok());
    ASSERT_TRUE(file->truncate(11).ok());
    ASSERT_TRUE(file->sync().ok());
    EXPECT_EQ(file->size().value(), 11U);
    Bytes buf(5);
    ASSERT_EQ(file->read_at(6, buf).value(), 5U);
    EXPECT_EQ(as_string_view(buf), "world");
    file.reset();

    ASSERT_TRUE(fs_.sync_directory(sub).ok());
    ASSERT_TRUE(fs_.rename(sub / "a", sub / "b").ok());
    EXPECT_EQ(fs_.list_directory(sub).value(), std::vector<std::string>{"b"});
    EXPECT_TRUE(fs_.exists(sub / "b").value());
    EXPECT_EQ(on_disk(sub / "b"), "hello world");
    {
        auto lock = fs_.lock_exclusive(dir_ / "LOCK");
        ASSERT_TRUE(lock.ok());
        EXPECT_EQ(real_.lock_exclusive(dir_ / "LOCK").code(), ErrorCode::unavailable);
    }
    EXPECT_GT(fs_.available_bytes(dir_.path()).value(), 0U);
    ASSERT_TRUE(fs_.remove_file(sub / "b").ok());
    ASSERT_TRUE(fs_.remove_tree(sub).ok());
    EXPECT_FALSE(exists_on_disk(sub));

    EXPECT_EQ(fs_.count(FsOp::open), 1U);
    EXPECT_EQ(fs_.count(FsOp::create_directory), 1U);
    EXPECT_EQ(fs_.count(FsOp::sync_directory), 1U);
    EXPECT_EQ(fs_.count(FsOp::rename), 1U);
    EXPECT_EQ(fs_.count(FsOp::remove_file), 1U);
    EXPECT_EQ(fs_.count(FsOp::remove_tree), 1U);
    EXPECT_EQ(fs_.count(FsOp::list_directory), 1U);
    EXPECT_EQ(fs_.count(FsOp::exists), 1U);
    EXPECT_EQ(fs_.count(FsOp::lock_exclusive), 1U);
    EXPECT_EQ(fs_.count(FsOp::available_bytes), 1U);
    EXPECT_EQ(fs_.count(FsOp::read_at), 1U);
    EXPECT_EQ(fs_.count(FsOp::write_at), 2U);
    EXPECT_EQ(fs_.count(FsOp::sync_data), 1U);
    EXPECT_EQ(fs_.count(FsOp::sync), 1U);
    EXPECT_EQ(fs_.count(FsOp::truncate), 1U);
    EXPECT_EQ(fs_.count(FsOp::size), 1U);
    // create_directory, open(create), 2 x write_at, sync_data, truncate, sync,
    // sync_directory, rename, lock_exclusive, remove_file, remove_tree.
    EXPECT_EQ(fs_.mutating_count(), 12U);
}

TEST_F(FaultInjectionFileSystemTest, OpeningWithoutCreatingIsNotMutating) {
    put(dir_ / "f", "x");
    ASSERT_TRUE(fs_.open(dir_ / "f", OpenMode::read_only).ok());
    ASSERT_TRUE(fs_.open(dir_ / "f", OpenMode::read_write).ok());
    EXPECT_EQ(fs_.mutating_count(), 0U);
    ASSERT_TRUE(fs_.open(dir_ / "f", OpenMode::create_or_open).ok());
    ASSERT_TRUE(fs_.open(dir_ / "g", OpenMode::create_exclusive).ok());
    EXPECT_EQ(fs_.mutating_count(), 2U);
    EXPECT_EQ(fs_.count(FsOp::open), 4U);
}

TEST_F(FaultInjectionFileSystemTest, FailsOnlyTheNthMatchingCall) {
    auto a = fs_.open(dir_ / "a.log", OpenMode::create_exclusive).value();
    auto b = fs_.open(dir_ / "b.log", OpenMode::create_exclusive).value();
    const auto rule = fs_.add_rule({.op = FsOp::sync_data, .path_contains = "a.log", .nth = 2});

    EXPECT_TRUE(a->sync_data().ok());
    EXPECT_TRUE(b->sync_data().ok()) << "a call on another path must not advance the rule";
    const Status second = a->sync_data();
    EXPECT_EQ(second.code(), ErrorCode::io_error);
    EXPECT_TRUE(is_injected(second));
    EXPECT_NE(second.error().message().find("sync_data"), std::string::npos);
    EXPECT_NE(second.error().message().find("a.log"), std::string::npos);
    EXPECT_TRUE(a->sync_data().ok());
    EXPECT_TRUE(b->sync().ok()) << "rules apply to one operation kind";

    EXPECT_EQ(fs_.times_fired(rule), 1U);
    EXPECT_EQ(fs_.count(FsOp::sync_data), 4U) << "failed calls are counted";
}

TEST_F(FaultInjectionFileSystemTest, TimesBoundsTheFailureWindow) {
    put(dir_ / "a", "a");
    const auto rule = fs_.add_rule({.op = FsOp::rename, .nth = 2, .times = 2});

    EXPECT_TRUE(fs_.rename(dir_ / "a", dir_ / "b").ok());
    EXPECT_FALSE(fs_.rename(dir_ / "b", dir_ / "c").ok());
    EXPECT_FALSE(fs_.rename(dir_ / "b", dir_ / "c").ok());
    EXPECT_TRUE(exists_on_disk(dir_ / "b")) << "a failed rename must not reach the disk";
    EXPECT_FALSE(exists_on_disk(dir_ / "c"));
    EXPECT_TRUE(fs_.rename(dir_ / "b", dir_ / "c").ok());
    EXPECT_EQ(on_disk(dir_ / "c"), "a");
    EXPECT_EQ(fs_.times_fired(rule), 2U);
}

TEST_F(FaultInjectionFileSystemTest, EveryCallFailsUntilRulesAreCleared) {
    auto file = fs_.open(dir_ / "seg.log", OpenMode::create_exclusive).value();
    const auto rule = fs_.add_rule({.op = FsOp::write_at,
                                    .path_contains = "seg",
                                    .times = kEveryCall,
                                    .code = ErrorCode::no_space});
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(file->write_at(0, as_bytes("x")).code(), ErrorCode::no_space);
    }
    EXPECT_EQ(file->size().value(), 0U) << "a write failed without short_write stores nothing";

    fs_.clear_rules();
    EXPECT_TRUE(file->write_at(0, as_bytes("x")).ok());
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "x");
    EXPECT_EQ(fs_.times_fired(rule), 5U) << "history survives clear_rules";
}

TEST_F(FaultInjectionFileSystemTest, PathPredicateSelectsCalls) {
    fs_.add_rule({.op = FsOp::open,
                  .path_matches = [](const fs::path& p) { return p.extension() == ".idx"; },
                  .times = kEveryCall,
                  .code = ErrorCode::permission_denied});

    EXPECT_EQ(fs_.open(dir_ / "0.idx", OpenMode::create_exclusive).code(),
              ErrorCode::permission_denied);
    EXPECT_FALSE(exists_on_disk(dir_ / "0.idx")) << "a failed open must not create the file";
    EXPECT_TRUE(fs_.open(dir_ / "0.log", OpenMode::create_exclusive).ok());
}

TEST_F(FaultInjectionFileSystemTest, BothPathFiltersMustAcceptTheSamePath) {
    fs_.add_rule({.op = FsOp::create_directory,
                  .path_contains = "topic",
                  .path_matches = [](const fs::path& p) { return p.filename() == "topic-1"; },
                  .times = kEveryCall});

    EXPECT_TRUE(fs_.create_directory(dir_ / "topic-0").ok());
    EXPECT_TRUE(fs_.create_directory(dir_ / "other").ok());
    EXPECT_FALSE(fs_.create_directory(dir_ / "topic-1").ok());
    EXPECT_FALSE(exists_on_disk(dir_ / "topic-1"));
}

TEST_F(FaultInjectionFileSystemTest, RenameMatchesEitherPath) {
    put(dir_ / "a", "a");
    put(dir_ / "snap", "s");
    const auto rule = fs_.add_rule({.op = FsOp::rename, .path_contains = "snap", .times = 2});

    EXPECT_FALSE(fs_.rename(dir_ / "a", dir_ / "snap").ok()) << "destination matches";
    EXPECT_FALSE(fs_.rename(dir_ / "snap", dir_ / "b").ok()) << "source matches";
    EXPECT_EQ(on_disk(dir_ / "snap"), "s");
    EXPECT_TRUE(fs_.rename(dir_ / "a", dir_ / "b").ok());
    EXPECT_EQ(fs_.times_fired(rule), 2U);
}

TEST_F(FaultInjectionFileSystemTest, FailedMutationsLeaveTheDiskUntouched) {
    put(dir_ / "keep", "0123456789");
    for (const FsOp op : {FsOp::create_directory, FsOp::remove_file, FsOp::remove_tree,
                          FsOp::truncate, FsOp::sync_directory, FsOp::lock_exclusive}) {
        fs_.add_rule({.op = op, .times = kEveryCall});
    }
    EXPECT_TRUE(is_injected(fs_.create_directory(dir_ / "d")));
    EXPECT_TRUE(is_injected(fs_.remove_file(dir_ / "keep")));
    EXPECT_TRUE(is_injected(fs_.remove_tree(dir_.path())));
    EXPECT_TRUE(is_injected(fs_.sync_directory(dir_.path())));
    EXPECT_TRUE(is_injected(fs_.lock_exclusive(dir_ / "LOCK")));
    auto file = fs_.open(dir_ / "keep", OpenMode::read_write).value();
    EXPECT_TRUE(is_injected(file->truncate(2)));

    EXPECT_FALSE(exists_on_disk(dir_ / "d"));
    EXPECT_FALSE(exists_on_disk(dir_ / "LOCK"));
    EXPECT_EQ(on_disk(dir_ / "keep"), "0123456789");
}

TEST_F(FaultInjectionFileSystemTest, ShortWriteStoresThePrefixThenFails) {
    auto file = fs_.open(dir_ / "seg.log", OpenMode::create_exclusive).value();
    fs_.add_rule({.op = FsOp::write_at, .short_write = 4});

    const Status torn = file->write_at(0, as_bytes("0123456789"));
    EXPECT_EQ(torn.code(), ErrorCode::io_error);
    EXPECT_NE(torn.error().message().find("stored 4 of 10 bytes"), std::string::npos)
        << torn.error().to_string();
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "0123");

    ASSERT_TRUE(file->write_at(4, as_bytes("456789")).ok()) << "the rule fired once";
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "0123456789");
}

TEST_F(FaultInjectionFileSystemTest, ShortWriteLongerThanTheBufferStoresAllOfItAndStillFails) {
    // The write reached the file but the caller saw an error: the outcome is
    // unknown to the caller, which must not assume either way.
    auto file = fs_.open(dir_ / "seg.log", OpenMode::create_exclusive).value();
    fs_.add_rule({.op = FsOp::write_at, .short_write = 100});
    EXPECT_TRUE(is_injected(file->write_at(0, as_bytes("abc"))));
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "abc");
}

TEST_F(FaultInjectionFileSystemTest, SpaceBudgetStoresWhatFitsThenFailsWithNoSpace) {
    auto file = fs_.open(dir_ / "seg.log", OpenMode::create_exclusive).value();
    fs_.set_space_budget(10);
    EXPECT_EQ(fs_.available_bytes(dir_.path()).value(), 10U);

    ASSERT_TRUE(file->write_at(0, as_bytes("012345")).ok());
    EXPECT_EQ(fs_.available_bytes(dir_.path()).value(), 4U);

    const Status partial = file->write_at(6, as_bytes("6789AB"));
    EXPECT_EQ(partial.code(), ErrorCode::no_space);
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "0123456789") << "the part that fits is stored";
    EXPECT_EQ(fs_.available_bytes(dir_.path()).value(), 0U);

    EXPECT_EQ(file->write_at(10, as_bytes("x")).code(), ErrorCode::no_space);
    EXPECT_EQ(file->size().value(), 10U) << "a full disk stores nothing more";
    EXPECT_TRUE(file->sync_data().ok()) << "only writes are limited by the budget";

    fs_.clear_space_budget();
    ASSERT_TRUE(file->write_at(10, as_bytes("x")).ok());
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "0123456789x");
}

TEST_F(FaultInjectionFileSystemTest, RuleErrorWinsOverTheBudgetButTheBudgetLimitsThePrefix) {
    auto file = fs_.open(dir_ / "seg.log", OpenMode::create_exclusive).value();
    fs_.set_space_budget(3);
    fs_.add_rule({.op = FsOp::write_at, .code = ErrorCode::io_error, .short_write = 8});

    EXPECT_EQ(file->write_at(0, as_bytes("0123456789")).code(), ErrorCode::io_error);
    EXPECT_EQ(on_disk(dir_ / "seg.log"), "012");
    EXPECT_EQ(fs_.available_bytes(dir_.path()).value(), 0U);
}

TEST_F(FaultInjectionFileSystemTest, CrashAfterLetsExactlyThatManyMutationsThrough) {
    put(dir_ / "existing", "keep");
    fs_.crash_after(2);
    ASSERT_TRUE(fs_.create_directory(dir_ / "d1").ok());
    auto file = fs_.open(dir_ / "f", OpenMode::create_exclusive).value();
    EXPECT_FALSE(fs_.crashed());

    const Status write = file->write_at(0, as_bytes("data"));
    EXPECT_EQ(write.code(), ErrorCode::io_error);
    EXPECT_TRUE(is_injected(write, "injected crash"));
    EXPECT_TRUE(fs_.crashed());

    EXPECT_FALSE(file->sync_data().ok());
    EXPECT_FALSE(file->sync().ok());
    EXPECT_FALSE(file->truncate(0).ok());
    EXPECT_FALSE(fs_.create_directory(dir_ / "d2").ok());
    EXPECT_FALSE(fs_.sync_directory(dir_.path()).ok());
    EXPECT_FALSE(fs_.rename(dir_ / "existing", dir_ / "moved").ok());
    EXPECT_FALSE(fs_.remove_file(dir_ / "existing").ok());
    EXPECT_FALSE(fs_.remove_tree(dir_ / "d1").ok());
    EXPECT_FALSE(fs_.open(dir_ / "g", OpenMode::create_or_open).ok());
    EXPECT_FALSE(fs_.lock_exclusive(dir_ / "LOCK").ok());

    // Reads and queries still work after the crash.
    auto reader = fs_.open(dir_ / "existing", OpenMode::read_only).value();
    Bytes buf(4);
    ASSERT_EQ(reader->read_at(0, buf).value(), 4U);
    EXPECT_EQ(as_string_view(buf), "keep");
    EXPECT_TRUE(fs_.exists(dir_ / "existing").value());
    EXPECT_FALSE(fs_.list_directory(dir_.path()).value().empty());

    // Exactly the first two mutations reached the disk.
    EXPECT_TRUE(exists_on_disk(dir_ / "d1"));
    EXPECT_EQ(on_disk(dir_ / "f"), "");
    EXPECT_FALSE(exists_on_disk(dir_ / "d2"));
    EXPECT_FALSE(exists_on_disk(dir_ / "g"));
    EXPECT_FALSE(exists_on_disk(dir_ / "moved"));
    EXPECT_FALSE(exists_on_disk(dir_ / "LOCK"));
    EXPECT_EQ(on_disk(dir_ / "existing"), "keep");
}

TEST_F(FaultInjectionFileSystemTest, CrashAfterZeroFailsTheFirstMutation) {
    fs_.crash_after(0);
    EXPECT_TRUE(fs_.exists(dir_ / "x").ok()) << "queries do not consume the crash budget";
    EXPECT_FALSE(fs_.crashed());
    EXPECT_FALSE(fs_.create_directory(dir_ / "x").ok());
    EXPECT_TRUE(fs_.crashed());
    EXPECT_FALSE(exists_on_disk(dir_ / "x"));
}

TEST_F(FaultInjectionFileSystemTest, RuleCanCrashTheProcessMidWrite) {
    auto file = fs_.open(dir_ / "00000000.log", OpenMode::create_exclusive).value();
    const auto rule = fs_.add_rule(
        {.op = FsOp::write_at, .path_contains = ".log", .nth = 2, .short_write = 3, .crash = true});

    ASSERT_TRUE(file->write_at(0, as_bytes("AAAA")).ok());
    EXPECT_FALSE(file->write_at(4, as_bytes("BBBB")).ok());
    EXPECT_TRUE(fs_.crashed());
    EXPECT_TRUE(is_injected(file->sync_data(), "injected crash"));
    EXPECT_EQ(fs_.times_fired(rule), 1U);

    EXPECT_EQ(on_disk(dir_ / "00000000.log"), "AAAABBB") << "the torn write left its prefix";
}

TEST_F(FaultInjectionFileSystemTest, CrashIsPermanentAndBypassesRules) {
    auto file = fs_.open(dir_ / "f", OpenMode::create_exclusive).value();
    const auto rule = fs_.add_rule({.op = FsOp::sync_data, .times = kEveryCall});
    fs_.crash();
    EXPECT_TRUE(is_injected(file->sync_data(), "injected crash"));
    EXPECT_EQ(fs_.times_fired(rule), 0U) << "a crashed call does not advance rules";
    fs_.clear_rules();
    fs_.clear_space_budget();
    EXPECT_FALSE(file->sync_data().ok());
    EXPECT_TRUE(fs_.crashed());
}

// write_file_atomically promises that after a crash the target holds either the
// old or the new contents. Crash after every possible number of mutations and
// check what a restarted process would read.
TEST_F(FaultInjectionFileSystemTest, AtomicWriteSurvivesACrashAtEveryStep) {
    const std::string old_text = "old";
    const std::string new_text = "new contents";
    std::uint64_t total = 0;
    {
        TempDir probe;
        put(probe / "snapshot", old_text);
        FaultInjectionFileSystem counter(real_);
        ASSERT_TRUE(
            io::write_file_atomically(counter, probe / "snapshot", as_bytes(new_text)).ok());
        total = counter.mutating_count();
    }
    ASSERT_GE(total, 4U) << "open, write, sync and rename at the least";

    bool saw_new_before_success = false;
    for (std::uint64_t k = 0; k <= total; ++k) {
        SCOPED_TRACE("crash after " + std::to_string(k) + " of " + std::to_string(total));
        TempDir run;
        put(run / "snapshot", old_text);
        FaultInjectionFileSystem faulty(real_);
        faulty.crash_after(k);

        const Status status =
            io::write_file_atomically(faulty, run / "snapshot", as_bytes(new_text));
        EXPECT_EQ(status.ok(), k == total);
        EXPECT_EQ(faulty.crashed(), k < total);

        const std::string after = on_disk(run / "snapshot");
        EXPECT_TRUE(after == old_text || after == new_text) << "found '" << after << "'";
        saw_new_before_success |= !status.ok() && after == new_text;
    }
    EXPECT_TRUE(saw_new_before_success)
        << "a crash between rename and directory sync leaves the new contents unacknowledged";
}

TEST_F(FaultInjectionFileSystemTest, AtomicWriteNeverExposesATornTemporaryFile) {
    for (const std::size_t stored : {0U, 1U, 5U}) {
        SCOPED_TRACE("torn after " + std::to_string(stored) + " bytes");
        TempDir run;
        put(run / "snapshot", "old");
        FaultInjectionFileSystem faulty(real_);
        faulty.add_rule(
            {.op = FsOp::write_at, .path_contains = ".tmp", .short_write = stored, .crash = true});

        EXPECT_FALSE(
            io::write_file_atomically(faulty, run / "snapshot", as_bytes("new contents")).ok());
        EXPECT_EQ(on_disk(run / "snapshot"), "old");
        EXPECT_EQ(on_disk(run / "snapshot.tmp"), std::string("new contents").substr(0, stored));
        EXPECT_EQ(faulty.count(FsOp::rename), 0U) << "no step after the crash was attempted";
    }
}

TEST_F(FaultInjectionFileSystemTest, ConcurrentCallsFailExactlyTheConfiguredWindow) {
    constexpr int kThreads = 8;
    constexpr std::uint64_t kCallsPerThread = 100;
    std::vector<std::unique_ptr<io::File>> files;
    files.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        files.push_back(
            fs_.open(dir_ / ("f" + std::to_string(t)), OpenMode::create_exclusive).value());
    }
    const auto rule = fs_.add_rule({.op = FsOp::sync_data, .nth = 101, .times = 50});

    std::atomic<int> failures{0};
    std::latch start(kThreads);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            start.arrive_and_wait();
            for (std::uint64_t i = 0; i < kCallsPerThread; ++i) {
                if (!files[static_cast<std::size_t>(t)]->sync_data().ok()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (std::thread& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(failures.load(), 50);
    EXPECT_EQ(fs_.times_fired(rule), 50U);
    EXPECT_EQ(fs_.count(FsOp::sync_data), kThreads * kCallsPerThread);
}

TEST_F(FaultInjectionFileSystemTest, ConcurrentWritersShareOneSpaceBudget) {
    constexpr int kThreads = 8;
    constexpr int kWritesPerThread = 100;
    constexpr std::size_t kRecord = 10;
    std::vector<std::unique_ptr<io::File>> files;
    files.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        files.push_back(
            fs_.open(dir_ / ("f" + std::to_string(t)), OpenMode::create_exclusive).value());
    }
    fs_.set_space_budget(500 * kRecord);

    std::atomic<int> accepted{0};
    std::latch start(kThreads);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            io::File& file = *files[static_cast<std::size_t>(t)];
            std::uint64_t offset = 0;
            start.arrive_and_wait();
            for (int i = 0; i < kWritesPerThread; ++i) {
                if (file.write_at(offset, as_bytes("0123456789")).ok()) {
                    accepted.fetch_add(1, std::memory_order_relaxed);
                    offset += kRecord;
                }
            }
        });
    }
    for (std::thread& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(accepted.load(), 500);
    std::uint64_t stored = 0;
    for (const auto& file : files) {
        stored += real_.open(file->path(), OpenMode::read_only).value()->size().value();
    }
    EXPECT_EQ(stored, 500 * kRecord);
}

TEST(FsOpTest, EveryOperationHasADistinctName) {
    std::set<std::string_view> names;
    for (std::size_t i = 0; i < kFsOpCount; ++i) {
        const std::string_view name = to_string(static_cast<FsOp>(i));
        EXPECT_NE(name, "unknown");
        names.insert(name);
    }
    EXPECT_EQ(names.size(), kFsOpCount);
}

TEST(FaultInjectionFileSystemDeathTest, MalformedRulesAbort) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    FaultInjectionFileSystem fs(io::posix_file_system());
    EXPECT_DEATH(fs.add_rule({.op = FsOp::sync, .short_write = 1}), "short_write");
    EXPECT_DEATH(fs.add_rule({.op = FsOp::sync, .nth = 0}), "nth");
    EXPECT_DEATH(fs.add_rule({.op = FsOp::sync, .times = 0}), "times");
    EXPECT_DEATH(fs.add_rule({.op = FsOp::sync, .code = ErrorCode::ok}), "code");
}

}  // namespace
}  // namespace rivet::test
