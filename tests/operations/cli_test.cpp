// rivet-admin as a user runs it: the real binary, its exit codes and output.

#include <fcntl.h>
#include <fstream>
#include <iterator>
#include <sys/wait.h>
#include <unistd.h>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "operations/fixture.hpp"
#include "storage/segment.hpp"
#include "support/file_damage.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using ::testing::HasSubstr;
using ::testing::StartsWith;

struct CommandResult {
    int exit_code = -1;
    std::string out;
    std::string err;
};

// Runs the rivet-admin binary with `args` (no shell), capturing its output.
CommandResult run_admin(const std::vector<std::string>& args) {
    TempDir capture("rivet-ops-cli");
    const fs::path out_path = capture / "stdout";
    const fs::path err_path = capture / "stderr";
    std::vector<std::string> argv_storage{RIVET_ADMIN_PATH};
    argv_storage.insert(argv_storage.end(), args.begin(), args.end());
    std::vector<char*> argv;
    argv.reserve(argv_storage.size() + 1);
    for (std::string& a : argv_storage) {
        argv.push_back(a.data());
    }
    argv.push_back(nullptr);

    const pid_t child = ::fork();
    if (child == 0) {
        const int out = ::open(out_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        const int err = ::open(err_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
        if (out < 0 || err < 0 || ::dup2(out, 1) < 0 || ::dup2(err, 2) < 0) {
            ::_exit(127);
        }
        ::execv(argv[0], argv.data());
        ::_exit(127);
    }
    CommandResult result;
    int status = 0;
    if (child < 0 || ::waitpid(child, &status, 0) != child) {
        ADD_FAILURE() << "cannot run " << RIVET_ADMIN_PATH;
        return result;
    }
    result.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    const auto slurp = [](const fs::path& p) {
        std::ifstream in(p, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    };
    result.out = slurp(out_path);
    result.err = slurp(err_path);
    return result;
}

constexpr int kOk = 0;
constexpr int kFindings = 1;
constexpr int kUsage = 2;
constexpr int kCannotOperate = 3;

class AdminCliTest : public ::testing::Test {
  protected:
    TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";
    std::string data_ = root_.string();

    void SetUp() override { copy_template(root_); }

    // The first partition of the first topic ("orders" in the fixture).
    fs::path orders0() const { return root_ / "topics" / "1" / "0"; }
};

TEST_F(AdminCliTest, UsageErrorsExitWithTwo) {
    for (const std::vector<std::string>& args : std::vector<std::vector<std::string>>{
             {},
             {"frobnicate"},
             {"verify"},
             {"verify", "--bogus", data_},
             {"verify", "--json", "--json", data_},
             {"export", data_},
             {"export", "--topic", "orders", "--partition", "x", data_},
             {"export", "--topic", "orders", "--from", "9", "--to", "3", data_},
             {"backup", data_},
             {"restore", data_},
             {"repair"},
             {"repair", "--apply", data_},
             {"repair", "--quarantine", (tmp_ / "q").string(), data_},
             {"repair", "--apply", "--quarantine", (root_ / "q").string(), data_}}) {
        const CommandResult r = run_admin(args);
        EXPECT_EQ(r.exit_code, kUsage) << ::testing::PrintToString(args) << "\n" << r.err;
        EXPECT_THAT(r.err, HasSubstr("usage: rivet-admin"));
    }
    EXPECT_EQ(run_admin({"--help"}).exit_code, kOk);
    const CommandResult version = run_admin({"--version"});
    EXPECT_EQ(version.exit_code, kOk);
    EXPECT_THAT(version.out, StartsWith("rivet-admin "));
}

TEST_F(AdminCliTest, VerifyExitCodesAndJson) {
    CommandResult r = run_admin({"verify", data_});
    EXPECT_EQ(r.exit_code, kOk) << r.out << r.err;
    EXPECT_THAT(r.out, HasSubstr("result      clean"));

    r = run_admin({"verify", "--json", data_});
    EXPECT_EQ(r.exit_code, kOk);
    EXPECT_THAT(r.out, StartsWith("{\"schema_version\":1,\"tool\":\"rivet-admin verify\""));
    EXPECT_THAT(r.out, HasSubstr("\"clean\":true"));
    EXPECT_THAT(r.out, HasSubstr("\"findings\":[]"));

    std::ofstream(orders0() / "stray.bin") << "x";
    r = run_admin({"verify", "--json", data_});
    EXPECT_EQ(r.exit_code, kFindings);
    EXPECT_THAT(r.out, HasSubstr("\"path\":\"topics/1/0/stray.bin\""));

    EXPECT_EQ(run_admin({"verify", (tmp_ / "missing").string()}).exit_code, kCannotOperate);
    EXPECT_EQ(run_admin({"verify", tmp_.path().string()}).exit_code, kCannotOperate)
        << "a directory without FORMAT";
}

TEST_F(AdminCliTest, InspectExitCodesAndJson) {
    const fs::path segment = orders0() / storage::segment_file_name(0);
    CommandResult r = run_admin({"inspect", segment.string()});
    EXPECT_EQ(r.exit_code, kOk) << r.out << r.err;
    EXPECT_THAT(r.out, StartsWith("rivet-admin inspect topics/1/0/" + storage::segment_file_name(0)
                                  + ": segment\n"));
    EXPECT_THAT(r.out, HasSubstr("result: well-formed and consistent"));

    r = run_admin({"inspect", "--json", "--limit", "1", "--records", segment.string()});
    EXPECT_EQ(r.exit_code, kOk);
    EXPECT_THAT(r.out, StartsWith("{\"schema_version\":1,\"tool\":\"rivet-admin inspect\","));
    EXPECT_THAT(r.out, HasSubstr("\"kind\":\"segment\",\"clean\":true,\"problems\":[]"));
    EXPECT_THAT(r.out, HasSubstr("\"listing_truncated\":true"));

    flip_byte(segment, 32 + 64 + 10);
    r = run_admin({"inspect", "--around", "106", "--context", "8", segment.string()});
    EXPECT_EQ(r.exit_code, kFindings) << r.out << r.err;
    EXPECT_THAT(r.out, HasSubstr("around byte 106: inside a damaged range"));
    EXPECT_THAT(r.out, HasSubstr("bytes [98, 114):"));
    EXPECT_THAT(r.out, HasSubstr("are damaged: checksum"));

    const std::string index = (orders0() / storage::index_file_name(0)).string();
    for (const std::vector<std::string>& args :
         std::vector<std::vector<std::string>>{{"inspect"},
                                               {"inspect", segment.string(), index},
                                               {"inspect", "--around", "x", segment.string()},
                                               {"inspect", "--as", "bogus", segment.string()},
                                               {"inspect", "--around", "40", index},
                                               {"inspect", "--preview", "5000", segment.string()},
                                               {"inspect", (orders0() / "stray.bin").string()}}) {
        std::ofstream(orders0() / "stray.bin") << "x";
        const CommandResult u = run_admin(args);
        EXPECT_EQ(u.exit_code, kUsage) << ::testing::PrintToString(args) << "\n" << u.err;
        EXPECT_THAT(u.err, HasSubstr("usage: rivet-admin"));
    }
    EXPECT_EQ(run_admin({"inspect", (orders0() / "missing.log").string()}).exit_code,
              kCannotOperate);
    r = run_admin({"inspect", "--as", "segment", (orders0() / "stray.bin").string()});
    EXPECT_EQ(r.exit_code, kFindings) << "a one-byte segment is damaged";
    EXPECT_THAT(r.out, HasSubstr("shorter than the 32-byte header"));
}

TEST_F(AdminCliTest, InfoExitCodesAndJson) {
    CommandResult r = run_admin({"info", data_});
    EXPECT_EQ(r.exit_code, kOk) << r.out << r.err;
    EXPECT_THAT(r.out, HasSubstr("result: this build reads every version present"));
    r = run_admin({"info", "--json", "--scan-batches", data_});
    EXPECT_EQ(r.exit_code, kOk);
    EXPECT_THAT(r.out, StartsWith("{\"schema_version\":1,\"tool\":\"rivet-admin info\""));
    EXPECT_THAT(r.out, HasSubstr("\"compatible\":true"));

    std::ofstream(root_ / "FORMAT", std::ios::trunc) << "rivet-data-directory 2\n";
    r = run_admin({"info", data_});
    EXPECT_EQ(r.exit_code, kFindings) << r.out;
    EXPECT_THAT(r.out, HasSubstr("data directory (FORMAT) version 2"));

    EXPECT_EQ(run_admin({"info"}).exit_code, kUsage);
    EXPECT_EQ(run_admin({"info", "--bogus", data_}).exit_code, kUsage);
    EXPECT_EQ(run_admin({"info", data_, data_}).exit_code, kUsage);
    EXPECT_EQ(run_admin({"info", (tmp_ / "missing").string()}).exit_code, kCannotOperate);
}

TEST_F(AdminCliTest, ExportWritesJsonLines) {
    const CommandResult r =
        run_admin({"export", "--topic", "orders", "--partition=1", "--from", "2", "--to=5", data_});
    ASSERT_EQ(r.exit_code, kOk) << r.err;
    EXPECT_EQ(std::count(r.out.begin(), r.out.end(), '\n'), 3);
    EXPECT_THAT(r.out, StartsWith("{\"topic\":\"orders\",\"partition\":1,\"offset\":2,"));
    EXPECT_THAT(r.err, HasSubstr("exported 3 records"));
    EXPECT_EQ(run_admin({"export", "--topic", "nope", data_}).exit_code, kCannotOperate);
}

TEST_F(AdminCliTest, BackupVerifyAndRestoreRoundTrip) {
    const std::string backup = (tmp_ / "backup").string();
    const std::string target = (tmp_ / "restored").string();
    CommandResult r = run_admin({"backup", data_, backup});
    ASSERT_EQ(r.exit_code, kOk) << r.err;
    EXPECT_THAT(r.out, HasSubstr("4 topics, 5 partitions"));
    EXPECT_EQ(run_admin({"backup", data_, backup}).exit_code, kCannotOperate)
        << "the destination exists";

    r = run_admin({"backup", "--verify", backup});
    EXPECT_EQ(r.exit_code, kOk) << r.out;
    EXPECT_THAT(r.out, HasSubstr("result: intact"));

    r = run_admin({"restore", backup, target});
    ASSERT_EQ(r.exit_code, kOk) << r.err;
    EXPECT_EQ(run_admin({"verify", target}).exit_code, kOk);
    EXPECT_EQ(run_admin({"restore", backup, target}).exit_code, kCannotOperate)
        << "an existing target is refused";

    // Damage one backed-up file: both verify and restore name it and refuse.
    const fs::path segment =
        fs::path(backup) / "topics" / "1" / "0" / storage::segment_file_name(0);
    test::flip_byte(segment, 50);
    r = run_admin({"backup", "--verify", backup});
    EXPECT_EQ(r.exit_code, kFindings);
    EXPECT_THAT(r.out, HasSubstr("topics/1/0/" + storage::segment_file_name(0)));
    r = run_admin({"restore", backup, (tmp_ / "second").string()});
    EXPECT_EQ(r.exit_code, kFindings);
    EXPECT_THAT(r.err, HasSubstr("topics/1/0/" + storage::segment_file_name(0)));
    EXPECT_FALSE(fs::exists(tmp_ / "second"));
}

TEST_F(AdminCliTest, ToolsRefuseADirectoryLockedByAnotherProcess) {
    const LockHolder holder(root_);
    const std::string pid = "pid " + std::to_string(holder.pid());
    for (const std::vector<std::string>& args : std::vector<std::vector<std::string>>{
             {"verify", data_},
             {"export", "--topic", "orders", data_},
             {"backup", data_, (tmp_ / "b").string()},
             {"repair", data_},
             {"repair", "--apply", "--quarantine", (tmp_ / "q").string(), data_},
             {"inspect", (orders0() / storage::segment_file_name(0)).string()},
             {"info", data_}}) {
        const CommandResult r = run_admin(args);
        EXPECT_EQ(r.exit_code, kCannotOperate) << args[0];
        EXPECT_THAT(r.err, HasSubstr(pid)) << args[0];
        EXPECT_THAT(r.err, HasSubstr("stop rivetd")) << args[0];
    }
    EXPECT_FALSE(fs::exists(tmp_ / "b"));
    const CommandResult live = run_admin({"verify", "--no-lock", data_});
    EXPECT_EQ(live.exit_code, kOk) << live.out;
    EXPECT_THAT(live.out, HasSubstr("--no-lock"));
    EXPECT_EQ(run_admin({"export", "--no-lock", "--topic", "events", data_}).exit_code, kOk);
}

TEST_F(AdminCliTest, RepairPlansThenAppliesAndTheResultVerifies) {
    CommandResult r = run_admin({"repair", data_});
    EXPECT_EQ(r.exit_code, kOk) << r.out << r.err;
    EXPECT_THAT(r.out, HasSubstr("0 need repair"));

    // Damage a batch in the middle of a sealed segment of orders/0.
    const auto segments = segment_files(orders0());
    ASSERT_GE(segments.size(), 3U);
    {
        std::fstream f(segments[1], std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(storage::kSegmentHeaderSize + 300));
        f.put('\x5A');
    }
    EXPECT_EQ(run_admin({"verify", data_}).exit_code, kFindings);

    r = run_admin({"repair", data_});
    EXPECT_EQ(r.exit_code, kFindings) << "a plan awaits --apply";
    EXPECT_THAT(r.out, HasSubstr("plan only; nothing was changed"));
    EXPECT_THAT(r.out, HasSubstr("needs repair"));
    EXPECT_THAT(r.out, HasSubstr("step  1  copy bytes"));

    const std::string quarantine = (tmp_ / "quarantine").string();
    r = run_admin({"repair", "--apply", "--quarantine", quarantine, "--json", data_});
    EXPECT_EQ(r.exit_code, kOk) << r.out << r.err;
    EXPECT_THAT(r.out, HasSubstr("\"applied\":true"));
    EXPECT_THAT(r.out, HasSubstr("\"clean\":true"));
    EXPECT_TRUE(fs::exists(fs::path(quarantine) / "1" / "0"));

    r = run_admin({"verify", data_});
    EXPECT_EQ(r.exit_code, kOk) << r.out;
    EXPECT_THAT(r.out, HasSubstr("removed by a repair"));
    EXPECT_EQ(run_admin({"repair", data_}).exit_code, kOk);
}

}  // namespace
}  // namespace rivet::test
