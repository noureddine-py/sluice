#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include "io/file_system.hpp"
#include "support/temp_dir.hpp"

namespace rivet::io {
namespace {

class PosixFileSystemTest : public ::testing::Test {
  protected:
    FileSystem& fs_ = posix_file_system();
    test::TempDir dir_;
};

TEST_F(PosixFileSystemTest, WriteReadRoundTripAtOffsets) {
    auto file = fs_.open(dir_ / "a.log", OpenMode::create_exclusive).value();
    ASSERT_TRUE(file->write_at(0, as_bytes("hello ")).ok());
    ASSERT_TRUE(file->write_at(6, as_bytes("world")).ok());
    ASSERT_TRUE(file->sync_data().ok());
    EXPECT_EQ(file->size().value(), 11U);

    Bytes buf(5);
    ASSERT_EQ(file->read_at(6, buf).value(), 5U);
    EXPECT_EQ(as_string_view(buf), "world");
}

TEST_F(PosixFileSystemTest, ReadPastEndReturnsShortCount) {
    auto file = fs_.open(dir_ / "a.log", OpenMode::create_exclusive).value();
    ASSERT_TRUE(file->write_at(0, as_bytes("abc")).ok());
    Bytes buf(10);
    EXPECT_EQ(file->read_at(1, buf).value(), 2U);
    EXPECT_EQ(file->read_at(100, buf).value(), 0U);

    const Status exact = read_exact(*file, 0, buf);
    ASSERT_FALSE(exact.ok());
    EXPECT_EQ(exact.code(), ErrorCode::corrupt_data);
}

TEST_F(PosixFileSystemTest, OpenModesMapErrors) {
    EXPECT_EQ(fs_.open(dir_ / "missing", OpenMode::read_only).code(), ErrorCode::not_found);
    ASSERT_TRUE(fs_.open(dir_ / "x", OpenMode::create_exclusive).ok());
    EXPECT_EQ(fs_.open(dir_ / "x", OpenMode::create_exclusive).code(), ErrorCode::already_exists);
    EXPECT_TRUE(fs_.open(dir_ / "x", OpenMode::create_or_open).ok());
    EXPECT_TRUE(fs_.open(dir_ / "x", OpenMode::read_write).ok());
}

TEST_F(PosixFileSystemTest, TruncateShrinksFile) {
    auto file = fs_.open(dir_ / "t", OpenMode::create_exclusive).value();
    ASSERT_TRUE(file->write_at(0, as_bytes("0123456789")).ok());
    ASSERT_TRUE(file->truncate(4).ok());
    EXPECT_EQ(file->size().value(), 4U);
}

TEST_F(PosixFileSystemTest, DirectoryOperations) {
    const auto sub = dir_ / "sub";
    ASSERT_TRUE(fs_.create_directory(sub).ok());
    ASSERT_TRUE(fs_.create_directory(sub).ok()) << "existing directory is not an error";
    ASSERT_TRUE(fs_.open(sub / "b", OpenMode::create_exclusive).ok());
    ASSERT_TRUE(fs_.open(sub / "a", OpenMode::create_exclusive).ok());
    ASSERT_TRUE(fs_.sync_directory(sub).ok());

    const auto names = fs_.list_directory(sub).value();
    EXPECT_EQ(names, (std::vector<std::string>{"a", "b"}));

    ASSERT_TRUE(fs_.rename(sub / "a", sub / "c").ok());
    EXPECT_FALSE(fs_.exists(sub / "a").value());
    EXPECT_TRUE(fs_.exists(sub / "c").value());

    ASSERT_TRUE(fs_.remove_file(sub / "c").ok());
    EXPECT_EQ(fs_.remove_file(sub / "c").code(), ErrorCode::not_found);

    ASSERT_TRUE(fs_.remove_tree(sub).ok());
    EXPECT_FALSE(fs_.exists(sub).value());
    EXPECT_TRUE(fs_.remove_tree(sub).ok()) << "missing tree is not an error";
}

TEST_F(PosixFileSystemTest, CreateDirectoryOverFileFails) {
    ASSERT_TRUE(fs_.open(dir_ / "f", OpenMode::create_exclusive).ok());
    EXPECT_FALSE(fs_.create_directory(dir_ / "f").ok());
}

TEST_F(PosixFileSystemTest, LockIsExclusiveWithinProcess) {
    auto first = fs_.lock_exclusive(dir_ / "LOCK");
    ASSERT_TRUE(first.ok());
    const auto second = fs_.lock_exclusive(dir_ / "LOCK");
    ASSERT_FALSE(second.ok());
    EXPECT_EQ(second.code(), ErrorCode::unavailable);
    EXPECT_NE(second.error().message().find("pid " + std::to_string(::getpid())),
              std::string::npos);

    first.value().reset();
    EXPECT_TRUE(fs_.lock_exclusive(dir_ / "LOCK").ok()) << "lock is released on destruction";
}

TEST_F(PosixFileSystemTest, LockIsExclusiveAcrossProcesses) {
    auto held = fs_.lock_exclusive(dir_ / "LOCK");
    ASSERT_TRUE(held.ok());
    const pid_t child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        // Child: must not acquire the lock the parent holds.
        const auto attempt = posix_file_system().lock_exclusive(dir_ / "LOCK");
        ::_exit(attempt.code() == ErrorCode::unavailable ? 0 : 1);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST_F(PosixFileSystemTest, SharedLocksCoexistAndExcludeTheExclusiveHolder) {
    EXPECT_EQ(fs_.lock_shared(dir_ / "LOCK").code(), ErrorCode::not_found)
        << "a shared lock never creates the file";
    { ASSERT_TRUE(fs_.lock_exclusive(dir_ / "LOCK").ok()); }
    const auto before = read_file(fs_, dir_ / "LOCK", 64).value();

    auto a = fs_.lock_shared(dir_ / "LOCK");
    auto b = fs_.lock_shared(dir_ / "LOCK");
    ASSERT_TRUE(a.ok() && b.ok()) << "shared holders coexist";
    EXPECT_EQ(fs_.lock_exclusive(dir_ / "LOCK").code(), ErrorCode::unavailable);
    a.value().reset();
    b.value().reset();
    EXPECT_EQ(read_file(fs_, dir_ / "LOCK", 64).value(), before) << "shared locks never write";

    auto exclusive = fs_.lock_exclusive(dir_ / "LOCK");
    ASSERT_TRUE(exclusive.ok());
    const auto refused = fs_.lock_shared(dir_ / "LOCK");
    EXPECT_EQ(refused.code(), ErrorCode::unavailable);
    EXPECT_NE(refused.error().message().find("pid"), std::string::npos);
}

TEST_F(PosixFileSystemTest, PermissionErrorsMapToPermissionDenied) {
    if (::geteuid() == 0) {
        GTEST_SKIP() << "root bypasses directory permissions";
    }
    const auto locked = dir_ / "readonly";
    ASSERT_TRUE(fs_.create_directory(locked).ok());
    ASSERT_EQ(::chmod(locked.c_str(), 0500), 0);
    const auto denied = fs_.open(locked / "f", OpenMode::create_exclusive);
    ASSERT_EQ(::chmod(locked.c_str(), 0700), 0);  // let TempDir clean up
    ASSERT_FALSE(denied.ok());
    EXPECT_EQ(denied.code(), ErrorCode::permission_denied);
    EXPECT_NE(denied.error().message().find("readonly/f"), std::string::npos)
        << "the message names the path";
}

TEST_F(PosixFileSystemTest, AtomicWriteReplacesContents) {
    const auto path = dir_ / "snapshot";
    ASSERT_TRUE(write_file_atomically(fs_, path, as_bytes("version-1")).ok());
    ASSERT_TRUE(write_file_atomically(fs_, path, as_bytes("v2")).ok());
    EXPECT_EQ(to_string(read_file(fs_, path, 1024).value()), "v2");
    EXPECT_FALSE(fs_.exists(dir_ / "snapshot.tmp").value());
}

TEST_F(PosixFileSystemTest, ReadFileEnforcesSizeLimit) {
    ASSERT_TRUE(write_file_atomically(fs_, dir_ / "big", as_bytes("0123456789")).ok());
    EXPECT_EQ(read_file(fs_, dir_ / "big", 9).code(), ErrorCode::resource_exhausted);
    EXPECT_TRUE(read_file(fs_, dir_ / "big", 10).ok());
}

TEST_F(PosixFileSystemTest, AvailableBytesIsReported) {
    EXPECT_GT(fs_.available_bytes(dir_.path()).value(), 0U);
}

}  // namespace
}  // namespace rivet::io
