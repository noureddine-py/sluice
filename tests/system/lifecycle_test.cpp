// Acceptance scenarios about the server process itself: configuration,
// startup, the data-directory lock and orderly shutdown (spec section 17:
// scenarios 2, 3 and 18).

#include <csignal>
#include <fstream>
#include <thread>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "system/system_fixture.hpp"

namespace rivet::test {
namespace {

using ::testing::HasSubstr;
using namespace std::chrono_literals;

// Scenarios 2 and 3.
TEST_F(SystemTest, StartsFromAValidatedConfigAndServesAMultiPartitionTopic) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    const CommandOutput checked =
        run_command(RIVETD_PATH, {"--check-config", rivetd->config_path()});
    EXPECT_EQ(checked.status, (ExitStatus{.exited = true, .code = 0})) << checked.err;
    EXPECT_THAT(checked.out, HasSubstr(": ok"));
    EXPECT_EQ(http_get(rivetd->metrics_port(), "/livez").status, 200);

    auto client = connect(rivetd->port());
    ASSERT_TRUE(client.ok()) << client.error().to_string();
    const auto created = client->create_topic("orders", 3);
    ASSERT_TRUE(created.ok()) << created.error().to_string() << "\n" << rivetd->describe();
    EXPECT_EQ(created->partitions.size(), 3U);
    const auto described = client->describe_topic("orders");
    ASSERT_TRUE(described.ok());
    for (const PartitionInfo& p : described->partitions) {
        EXPECT_EQ(p.state, PartitionState::healthy);
        EXPECT_EQ(p.high_watermark, 0U);
    }
    EXPECT_EQ(client->create_topic("orders", 3).code(), ErrorCode::already_exists);
}

TEST_F(SystemTest, AnInvalidConfigurationIsRejectedBeforeStarting) {
    const auto config = tmp_ / "bad.conf";
    std::ofstream(config) << "[server]\nport = 99999\n[storage]\ndata_dir = \"" << data_.string()
                          << "\"\n";
    const CommandOutput checked = run_command(RIVETD_PATH, {"--check-config", config.string()});
    EXPECT_EQ(checked.status, (ExitStatus{.exited = true, .code = 3}));
    EXPECT_THAT(checked.err, HasSubstr("port"));
    const CommandOutput started = run_command(RIVETD_PATH, {"--config", config.string()});
    EXPECT_EQ(started.status, (ExitStatus{.exited = true, .code = 3}));
    EXPECT_FALSE(std::filesystem::exists(data_)) << "nothing is created for a bad configuration";
}

// Scenario 18.
TEST_F(SystemTest, ASecondServerOnTheSameDataDirectoryExitsNamingTheLockHolder) {
    auto first = start();
    ASSERT_NE(first, nullptr);
    RivetdProcess second(tmp_.path(), {.data_dir = data_});
    const auto exited = second.wait_exit();
    EXPECT_EQ(exited, (ExitStatus{.exited = true, .code = 4})) << second.describe();
    EXPECT_THAT(second.stderr_text(),
                HasSubstr("locked by another process (pid " + std::to_string(first->pid()) + ")"));
    EXPECT_EQ(http_get(first->metrics_port(), "/readyz").status, 200)
        << "the first server is unaffected";
}

TEST_F(SystemTest, SigtermWithLongPollsInFlightExitsCleanly) {
    auto rivetd = start();
    ASSERT_NE(rivetd, nullptr);
    {
        auto admin = connect(rivetd->port());
        ASSERT_TRUE(admin.ok()) << admin.error().to_string();
        ASSERT_TRUE(admin->create_topic("quiet", 1).ok());
    }
    // The SDK re-sends a fetch whose connection was lost until its deadline
    // (20 s of waiting plus the request timeout), so a poll finishing well
    // before that was answered, not dropped.
    constexpr int kPolls = 3;
    std::vector<std::chrono::steady_clock::duration> waited(kPolls);
    std::vector<std::thread> pollers;
    pollers.reserve(kPolls);
    for (int i = 0; i < kPolls; ++i) {
        pollers.emplace_back([&, i] {
            auto client = connect(rivetd->port());
            if (!client.ok()) {
                ADD_FAILURE() << client.error().to_string();
                return;
            }
            const auto started = std::chrono::steady_clock::now();
            (void)client->fetch("quiet", 0, 0, FetchOptions{.max_wait = 20s});
            waited[static_cast<std::size_t>(i)] = std::chrono::steady_clock::now() - started;
        });
    }
    ASSERT_TRUE(eventually([&] { return metric(*rivetd, "rivet_requests_in_flight") >= kPolls; }))
        << "the long polls never reached the server";

    const auto stopping = std::chrono::steady_clock::now();
    const auto status = rivetd->stop(SIGTERM);
    for (std::thread& t : pollers) {
        t.join();
    }
    EXPECT_EQ(status, (ExitStatus{.exited = true, .code = 0})) << rivetd->describe();
    EXPECT_LT(std::chrono::steady_clock::now() - stopping, 10s);
    for (const auto& w : waited) {
        EXPECT_LT(w, 15s) << "a long poll was left hanging instead of being answered or closed";
    }
    EXPECT_THAT(rivetd->stderr_text(), HasSubstr("event=shutdown_complete"));
}

}  // namespace
}  // namespace rivet::test
