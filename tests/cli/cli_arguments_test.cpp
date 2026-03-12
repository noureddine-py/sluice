// rivetctl's parsing and mapping, without a server: options, value syntaxes,
// the exit-code table and the text formats.

#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "cli/arguments.hpp"
#include "cli/cli.hpp"
#include "cli/output.hpp"

namespace rivet::cli {
namespace {

using ::testing::HasSubstr;
using ::testing::Not;
using Kind = OptionSpec::Kind;

const std::vector<OptionSpec> kOptions{
    {"--json", Kind::flag},
    {"--partitions", Kind::value, "N"},
    {"--header", Kind::repeated, "NAME=VALUE"},
    {"--help", Kind::flag},
};

Result<Arguments> parse(std::vector<std::string> args) {
    return parse_arguments(args, kOptions);
}

TEST(CliArguments, SeparatesFlagsValuesRepeatsAndPositionals) {
    const Result<Arguments> a = parse({"topic", "create", "--partitions", "3", "orders", "--json",
                                       "--header=a=b", "--header", "c=d", "-h"});
    ASSERT_TRUE(a.ok()) << a.error().to_string();
    EXPECT_EQ(a->positionals, (std::vector<std::string>{"topic", "create", "orders"}));
    EXPECT_TRUE(a->has("--json"));
    EXPECT_TRUE(a->has("--help"));  // -h
    EXPECT_EQ(a->value("--partitions"), std::optional<std::string>("3"));
    EXPECT_EQ(a->all("--header"), (std::vector<std::string>{"a=b", "c=d"}));
    EXPECT_EQ(a->value("--missing"), std::nullopt);
}

TEST(CliArguments, TreatsEverythingAfterADoubleDashAsPositional) {
    const Result<Arguments> a = parse({"publish", "t", "--", "--json", "-1"});
    ASSERT_TRUE(a.ok());
    EXPECT_EQ(a->positionals, (std::vector<std::string>{"publish", "t", "--json", "-1"}));
    EXPECT_FALSE(a->has("--json"));
}

TEST(CliArguments, RejectsMalformedOptions) {
    EXPECT_THAT(parse({"--bogus"}).error().message(), HasSubstr("unknown option --bogus"));
    EXPECT_THAT(parse({"--partitions"}).error().message(), HasSubstr("needs a value"));
    EXPECT_THAT(parse({"--partitions", "1", "--partitions", "2"}).error().message(),
                HasSubstr("given twice"));
    EXPECT_THAT(parse({"--json=yes"}).error().message(), HasSubstr("takes no value"));
    // An unknown option's value is never repeated: it could be a secret.
    EXPECT_THAT(parse({"--secret=hunter2"}).error().message(), Not(HasSubstr("hunter2")));
}

TEST(CliArguments, ParsesServerAddresses) {
    Result<ServerAddress> s = parse_server("db1.example.org:9000");
    ASSERT_TRUE(s.ok());
    EXPECT_EQ(s->host, "db1.example.org");
    EXPECT_EQ(s->port, 9000);
    s = parse_server("localhost");
    ASSERT_TRUE(s.ok());
    EXPECT_EQ(s->port, 7480);
    s = parse_server("[::1]:7481");
    ASSERT_TRUE(s.ok());
    EXPECT_EQ(s->host, "::1");
    EXPECT_EQ(s->port, 7481);
    for (const char* bad :
         {"", ":80", "host:", "host:0", "host:65536", "host:x", "::1:80", "[]:1"}) {
        EXPECT_EQ(parse_server(bad).code(), ErrorCode::invalid_argument) << bad;
    }
}

TEST(CliArguments, ParsesDurationsSizesAndRetention) {
    EXPECT_EQ(parse_positive_duration("--timeout", "500ms").value(),
              std::chrono::milliseconds(500));
    EXPECT_EQ(parse_positive_duration("--timeout", "2m").value(), std::chrono::minutes(2));
    EXPECT_EQ(parse_positive_duration("--timeout", "0").code(), ErrorCode::invalid_argument);
    EXPECT_THAT(parse_positive_duration("--timeout", "soon").error().message(), HasSubstr("500ms"));
    EXPECT_EQ(parse_retention("unlimited").value(), -1);
    EXPECT_EQ(parse_retention("7d").value(), 7LL * 24 * 3600 * 1000);
    EXPECT_EQ(parse_retention_bytes("10GiB").value(), 10LL << 30);
    EXPECT_EQ(parse_retention_bytes("unlimited").value(), -1);
    EXPECT_EQ(parse_retention_bytes("0").code(), ErrorCode::invalid_argument);
    EXPECT_EQ(parse_size_value("--segment-bytes", "64MiB").value(), 64U << 20U);
    EXPECT_EQ(parse_size_value("--segment-bytes", "64MB").code(), ErrorCode::invalid_argument);
    EXPECT_EQ(parse_count("--max", "12", 100).value(), 12U);
    EXPECT_EQ(parse_count("--max", "101", 100).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(parse_count("--max", "-1", 100).code(), ErrorCode::invalid_argument);
}

TEST(CliArguments, ParsesStartPositions) {
    EXPECT_EQ(parse_start("--from", "earliest")->kind, StartSpec::Kind::earliest);
    EXPECT_EQ(parse_start("--from", "latest")->kind, StartSpec::Kind::latest);
    Result<StartSpec> s = parse_start("--from", "offset:42");
    ASSERT_TRUE(s.ok());
    EXPECT_EQ(s->kind, StartSpec::Kind::offset);
    EXPECT_EQ(s->offset, 42U);
    EXPECT_EQ(parse_start("--from", "17")->offset, 17U);
    s = parse_start("--from", "time:1700000000000");
    ASSERT_TRUE(s.ok());
    EXPECT_EQ(s->kind, StartSpec::Kind::time);
    EXPECT_EQ(s->time_ms, 1'700'000'000'000);
    s = parse_start("--from", "time:2001-09-09T01:46:40Z");
    ASSERT_TRUE(s.ok());
    EXPECT_EQ(s->time_ms, 1'000'000'000'000);
    for (const char* bad : {"yesterday", "offset:", "offset:-1", "time:", "time:noon", ""}) {
        EXPECT_EQ(parse_start("--from", bad).code(), ErrorCode::invalid_argument) << bad;
    }
    EXPECT_EQ(parse_header("trace=abc=def").value(),
              (std::pair<std::string, std::string>("trace", "abc=def")));
    EXPECT_EQ(parse_header("=x").code(), ErrorCode::invalid_argument);
    EXPECT_EQ(parse_header("x").code(), ErrorCode::invalid_argument);
}

TEST(CliExitCodes, MapEveryFailureCategory) {
    EXPECT_EQ(exit_code_for(ErrorCode::ok), kExitOk);
    EXPECT_EQ(exit_code_for(ErrorCode::unknown_topic), kExitFailed);
    EXPECT_EQ(exit_code_for(ErrorCode::invalid_argument), kExitFailed);
    EXPECT_EQ(exit_code_for(ErrorCode::already_exists), kExitFailed);
    EXPECT_EQ(exit_code_for(ErrorCode::unavailable), kExitUnreachable);
    EXPECT_EQ(exit_code_for(ErrorCode::protocol_error), kExitUnreachable);
    EXPECT_EQ(exit_code_for(ErrorCode::timed_out), kExitTimedOut);
    EXPECT_EQ(exit_code_for(ErrorCode::not_sent), kExitTimedOut);
    EXPECT_EQ(exit_code_for(ErrorCode::unauthenticated), kExitDenied);
    EXPECT_EQ(exit_code_for(ErrorCode::permission_denied), kExitDenied);
    EXPECT_EQ(exit_code_for(ErrorCode::outcome_unknown), kExitOutcomeUnknown);
    // The documented values never change.
    EXPECT_EQ(kExitUsage, 2);
    EXPECT_EQ(kExitUnreachable, 3);
    EXPECT_EQ(kExitTimedOut, 4);
    EXPECT_EQ(kExitDenied, 5);
    EXPECT_EQ(kExitOutcomeUnknown, 6);
}

TEST(CliOutput, FormatsDurationsSizesAndBytes) {
    EXPECT_EQ(format_duration_ms(7LL * 86'400'000), "7d");
    EXPECT_EQ(format_duration_ms(90'000), "90s");
    EXPECT_EQ(format_duration_ms(1'500), "1500ms");
    EXPECT_EQ(format_duration_ms(-1), "unlimited");
    EXPECT_EQ(format_size(64LL << 20), "64MiB");
    EXPECT_EQ(format_size(1'500), "1500");
    EXPECT_EQ(format_size(-1), "unlimited");
    EXPECT_EQ(escape_text(std::string("a\\b\n\x01\xff", 6)), "a\\\\b\\x0a\\x01\\xff");
}

}  // namespace
}  // namespace rivet::cli
