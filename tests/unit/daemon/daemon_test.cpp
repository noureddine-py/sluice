#include "daemon/daemon.hpp"

#include <cstdio>
#include <string>
#include <string_view>
#include <vector>

#include <asio/connect.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <gtest/gtest.h>

#include "observability/log.hpp"
#include "support/temp_dir.hpp"

namespace rivet::daemon {
namespace {

using namespace std::chrono_literals;

config::DaemonSettings settings_for(const test::TempDir& dir, const std::string& extra = "") {
    auto s = config::load_settings_text(
        "[server]\nport = 0\n[storage]\ndata_dir = \"" + (dir / "data").string()
        + "\"\ncreate_data_dir = true\n[metrics]\nport = 0\n" + extra);
    EXPECT_TRUE(s.ok()) << s.error().to_string();
    return std::move(s).value();
}

// Captures the process-wide log; take() hands the logger back to stderr
// before returning the lines, so nothing appends to them afterwards.
class LogCapture {
  public:
    LogCapture() {
        obs::logger().set_sink([this](std::string_view line) { lines_.emplace_back(line); });
    }
    LogCapture(const LogCapture&) = delete;
    LogCapture& operator=(const LogCapture&) = delete;
    ~LogCapture() { release(); }

    std::vector<std::string> take() {
        release();
        return std::move(lines_);
    }

  private:
    static void release() {
        obs::logger().set_sink([](std::string_view line) {
            (void)std::fwrite(line.data(), 1, line.size(), stderr);
            (void)std::fputc('\n', stderr);
        });
    }

    std::vector<std::string> lines_;
};

std::string http_get(std::uint16_t port, const std::string& path) {
    asio::io_context io;
    asio::ip::tcp::socket s(io);
    s.connect(asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    const std::string request = "GET " + path + " HTTP/1.1\r\nHost: test\r\n\r\n";
    asio::write(s, asio::buffer(request));
    std::string response;
    asio::error_code ec;
    asio::read(s, asio::dynamic_buffer(response), ec);
    return response;
}

TEST(DaemonSettings, MapsOntoBrokerAndTopicDefaults) {
    test::TempDir dir;
    const auto s = settings_for(dir,
                                "[topic_defaults]\ndurability = os-buffered\nretention = 0\n"
                                "retention_bytes = 1GiB\n[limits]\nmax_record_value_bytes = 2MiB\n"
                                "[groups]\nmax_groups = 7\n");
    const broker::BrokerConfig b = broker_config_from(s);
    EXPECT_EQ(b.data_dir, dir / "data");
    EXPECT_TRUE(b.create_data_dir);
    EXPECT_EQ(b.record_limits.max_value_bytes, 2U << 20U);
    EXPECT_EQ(b.groups.max_groups, 7U);
    EXPECT_TRUE(b.record_limits.validate().ok());
    const catalog::TopicConfig t = topic_defaults_from(s);
    EXPECT_EQ(t.durability, storage::Durability::os_buffered);
    EXPECT_FALSE(t.retention_ms.has_value()) << "retention = 0 means unlimited";
    EXPECT_EQ(t.retention_bytes, 1ULL << 30U);
    EXPECT_TRUE(t.validate().ok());
}

TEST(Daemon, StartsServesOperationalEndpointsAndStops) {
    test::TempDir dir;
    auto d = Daemon::start(settings_for(dir));
    ASSERT_TRUE(d.ok()) << d.error().to_string();
    ASSERT_NE((*d)->metrics_port(), 0);
    EXPECT_TRUE(http_get((*d)->metrics_port(), "/readyz").starts_with("HTTP/1.1 200"));
    const std::string metrics = http_get((*d)->metrics_port(), "/metrics");
    EXPECT_NE(metrics.find("rivet_ready 1\n"), std::string::npos) << metrics;
    EXPECT_NE(metrics.find("rivet_incarnation 1\n"), std::string::npos);
    (*d)->stop();
    (*d)->stop();  // idempotent
}

TEST(Daemon, LogsItsListenerOnceWithItsSecurity) {
    test::TempDir dir;
    LogCapture capture;
    auto d = Daemon::start(settings_for(dir));
    ASSERT_TRUE(d.ok()) << d.error().to_string();
    const std::string port = std::to_string((*d)->port());
    (*d)->stop();
    std::vector<std::string> listening;
    for (std::string& line : capture.take()) {
        if (line.find(" event=server_listening ") != std::string::npos) {
            listening.push_back(std::move(line));
        }
    }
    ASSERT_EQ(listening.size(), 1U) << "one listener, one event";
    EXPECT_NE(listening[0].find(" port=" + port + " "), std::string::npos) << listening[0];
    EXPECT_NE(listening[0].find(" threads="), std::string::npos) << listening[0];
    EXPECT_NE(listening[0].find(" tls=false authentication=false"), std::string::npos)
        << listening[0];
}

TEST(Daemon, SecondDaemonOnSameDataDirectoryFailsToStart) {
    test::TempDir dir;
    auto first = Daemon::start(settings_for(dir));
    ASSERT_TRUE(first.ok());
    auto second = Daemon::start(settings_for(dir));
    ASSERT_FALSE(second.ok());
    EXPECT_EQ(second.code(), ErrorCode::unavailable);
}

TEST(Daemon, RefusesPlaintextRemoteListenerUnlessExplicitlyAllowed) {
    test::TempDir dir;
    auto s = settings_for(dir);
    s.listen_address = "0.0.0.0";
    const auto refused = Daemon::start(s);
    ASSERT_FALSE(refused.ok());
    EXPECT_EQ(refused.code(), ErrorCode::invalid_argument);
    EXPECT_NE(refused.error().message().find("allow_insecure_remote"), std::string::npos);
    s.allow_insecure_remote = true;
    auto allowed = Daemon::start(s);
    ASSERT_TRUE(allowed.ok()) << allowed.error().to_string();
    EXPECT_NE((*allowed)->port(), 0);
}

TEST(Daemon, UnusableMetricsAddressFailsCleanly) {
    test::TempDir dir;
    auto d = Daemon::start(settings_for(dir, "listen_address = \"not-an-address\"\n"));
    ASSERT_FALSE(d.ok());
    EXPECT_EQ(d.code(), ErrorCode::invalid_argument);
    // The failed start released the data directory.
    EXPECT_TRUE(Daemon::start(settings_for(dir)).ok());
}

}  // namespace
}  // namespace rivet::daemon
