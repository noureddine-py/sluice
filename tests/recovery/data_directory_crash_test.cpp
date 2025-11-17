// Crash campaign over first-time initialisation of a data directory
// (docs/contracts/metadata.md, "Data directory").

#include <format>

#include <gtest/gtest.h>

#include "catalog/catalog.hpp"
#include "catalog/data_directory.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::catalog {
namespace {

namespace fs = std::filesystem;
using test::FaultInjectionFileSystem;

// Regression test for a defect this campaign found (fixed by Hassan by
// recognising an interrupted initialisation). Original report: DataDirectory::open
// creates LOCK, meta/, meta/log/, topics/ and trash/ before it writes FORMAT,
// and refuses any non-empty directory without FORMAT. A crash after the first
// subdirectory is created and before FORMAT is renamed into place therefore
// leaves a directory that create_if_missing refuses forever ("is not empty and
// has no FORMAT marker"), although Rivet created every entry in it. The
// contract says a directory without FORMAT is initialised when the caller asks
// for that, and the lifecycle rules require every interrupted persistence
// sequence to be resumable at startup.
TEST(DataDirectoryCrashTest, InterruptedInitialisationCanBeCompleted) {
    io::FileSystem& real = io::posix_file_system();
    std::uint64_t total = 0;
    {
        test::TempDir probe("rivet-recovery");
        FaultInjectionFileSystem counter(real);
        ASSERT_TRUE(
            DataDirectory::open(counter, probe / "data", DataDirectoryMode::create_if_missing)
                .ok());
        total = counter.mutating_count();
    }
    for (std::uint64_t n = 0; n < total; ++n) {
        SCOPED_TRACE(std::format("crash after {} of {} initialisation mutations", n, total));
        test::TempDir tmp("rivet-recovery");
        {
            FaultInjectionFileSystem faulty(real);
            faulty.crash_after(n);
            EXPECT_FALSE(
                DataDirectory::open(faulty, tmp / "data", DataDirectoryMode::create_if_missing)
                    .ok());
        }
        auto dir = DataDirectory::open(real, tmp / "data", DataDirectoryMode::create_if_missing);
        ASSERT_TRUE(dir.ok())
            << dir.error().to_string() << "; left behind: "
            << ::testing::PrintToString(
                   real.list_directory(tmp / "data").value_or(std::vector<std::string>{}));
        test::ManualClock clock;
        CatalogRecovery recovery;
        EXPECT_TRUE(Catalog::open(**dir, clock, CatalogOptions{}, recovery).ok());
    }
}

}  // namespace
}  // namespace rivet::catalog
