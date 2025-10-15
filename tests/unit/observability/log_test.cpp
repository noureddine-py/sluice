#include "observability/log.hpp"

#include <vector>

#include <gtest/gtest.h>

namespace rivet::obs {
namespace {

TEST(LogFormat, LogfmtWithTimestampLevelAndEvent) {
    const std::string line = Logger::format(
        1'763'208'000'123, LogLevel::warn, "partition_truncated",
        {{"topic", "orders"}, {"partition", 3}, {"bytes", std::uint64_t{42}}, {"clean", false}});
    EXPECT_EQ(line,
              "ts=2025-11-15T12:00:00.123Z level=warn event=partition_truncated topic=orders "
              "partition=3 bytes=42 clean=false");
}

TEST(LogFormat, QuotesAndEscapesUnsafeValues) {
    const std::string line = Logger::format(0, LogLevel::info, "e",
                                            {{"msg", "a b"},
                                             {"q", "say \"hi\""},
                                             {"nl", "x\ny"},
                                             {"empty", ""},
                                             {"eq", "a=b"},
                                             {"ctl", "\x01"}});
    EXPECT_NE(line.find("msg=\"a b\""), std::string::npos);
    EXPECT_NE(line.find(R"(q="say \"hi\"")"), std::string::npos);
    EXPECT_NE(line.find(R"(nl="x\ny")"), std::string::npos);
    EXPECT_NE(line.find("empty=\"\""), std::string::npos);
    EXPECT_NE(line.find("eq=\"a=b\""), std::string::npos);
    EXPECT_NE(line.find(R"(ctl="\x01")"), std::string::npos);
    EXPECT_EQ(line.find('\n'), std::string::npos) << "one event is always one line";
}

TEST(LogFormat, RedactedValuesNeverAppear) {
    const std::string line = Logger::format(0, LogLevel::info, "auth_failed",
                                            {{"principal", "svc"}, {"token", Redacted{}}});
    EXPECT_NE(line.find("token=***"), std::string::npos);
}

TEST(Logger, LevelFilteringAndSink) {
    Logger log;
    std::vector<std::string> lines;
    log.set_sink([&](std::string_view l) { lines.emplace_back(l); });
    log.set_level(LogLevel::warn);
    log.log(LogLevel::info, "ignored", {});
    log.log(LogLevel::error, "kept", {{"k", 1}});
    ASSERT_EQ(lines.size(), 1U);
    EXPECT_NE(lines[0].find("event=kept k=1"), std::string::npos);
    EXPECT_FALSE(log.enabled(LogLevel::debug));
}

TEST(Logger, ParseLevel) {
    LogLevel l = LogLevel::info;
    EXPECT_TRUE(parse_log_level("debug", l));
    EXPECT_EQ(l, LogLevel::debug);
    EXPECT_FALSE(parse_log_level("verbose", l));
    EXPECT_EQ(l, LogLevel::debug);
}

}  // namespace
}  // namespace rivet::obs
