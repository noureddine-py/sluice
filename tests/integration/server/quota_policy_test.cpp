#include "server/quota_policy.hpp"

#include <string>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

namespace rivet::server {
namespace {

using ::testing::HasSubstr;

constexpr std::uint64_t KiB = 1024;
constexpr std::uint64_t MiB = 1024 * KiB;

QuotaPolicy parsed(std::string_view text) {
    Result<QuotaPolicy> policy = QuotaPolicy::parse(text);
    EXPECT_TRUE(policy.ok()) << policy.error().to_string();
    return policy.ok() ? std::move(policy).value() : QuotaPolicy{};
}

std::string error_of(std::string_view text) {
    const Result<QuotaPolicy> policy = QuotaPolicy::parse(text);
    EXPECT_FALSE(policy.ok()) << text;
    EXPECT_EQ(policy.code(), ErrorCode::invalid_argument);
    return policy.ok() ? std::string() : policy.error().message();
}

TEST(QuotaPolicy, ParsesTheDocumentedExample) {
    const QuotaPolicy p = parsed(
        "# scope     pattern       direction  rate      [burst SIZE]\n"
        "topic       orders        publish    10MiB\n"
        "topic       telemetry-*   publish    50MiB     burst 100MiB\n"
        "topic\ttelemetry-*\tfetch\t200MiB   # tabs work too\n"
        "\n"
        "principal   analytics     fetch      100MiB\n"
        "principal   *             publish    20MiB\n");
    EXPECT_EQ(p.rules(), 5U);
    EXPECT_EQ(p.limit(QuotaScope::topic, QuotaDirection::publish, "orders"),
              (QuotaLimit{.bytes_per_second = 10 * MiB, .burst_bytes = 10 * MiB}))
        << "the burst defaults to one second of the rate";
    EXPECT_EQ(p.limit(QuotaScope::topic, QuotaDirection::publish, "telemetry-eu"),
              (QuotaLimit{.bytes_per_second = 50 * MiB, .burst_bytes = 100 * MiB}));
    EXPECT_EQ(p.limit(QuotaScope::topic, QuotaDirection::fetch, "telemetry-eu")->bytes_per_second,
              200 * MiB);
    EXPECT_FALSE(p.limit(QuotaScope::topic, QuotaDirection::fetch, "orders").has_value());
    EXPECT_EQ(p.limit(QuotaScope::principal, QuotaDirection::fetch, "analytics")->bytes_per_second,
              100 * MiB);
    EXPECT_EQ(p.limit(QuotaScope::principal, QuotaDirection::publish, "anyone")->bytes_per_second,
              20 * MiB);
    // Scopes are separate: a topic named like a principal is not limited by
    // the principal rule.
    EXPECT_FALSE(p.limit(QuotaScope::topic, QuotaDirection::fetch, "analytics").has_value());
}

TEST(QuotaPolicy, TheMostSpecificRuleDecides) {
    const QuotaPolicy p = parsed(
        "topic *          publish 1KiB\n"
        "topic orders-*   publish 2KiB\n"
        "topic orders-eu* publish 3KiB\n"
        "topic orders-eu  publish 4KiB\n");
    const auto rate = [&p](std::string_view topic) {
        return p.limit(QuotaScope::topic, QuotaDirection::publish, topic)->bytes_per_second;
    };
    EXPECT_EQ(rate("orders-eu"), 4 * KiB);       // exact
    EXPECT_EQ(rate("orders-eu-west"), 3 * KiB);  // longest prefix
    EXPECT_EQ(rate("orders-us"), 2 * KiB);       // shorter prefix
    EXPECT_EQ(rate("audit"), 1 * KiB);           // '*'
    EXPECT_EQ(rate("orders"), 1 * KiB) << "'orders-*' needs the dash";
}

TEST(QuotaPolicy, AnEmptyPolicyLimitsNothing) {
    const QuotaPolicy p = parsed("# nothing yet\n\n   \n");
    EXPECT_TRUE(p.empty());
    EXPECT_FALSE(p.limit(QuotaScope::topic, QuotaDirection::publish, "orders").has_value());
}

TEST(QuotaPolicy, ErrorsNameTheLineAndTheProblem) {
    EXPECT_THAT(error_of("topic a publish 1KiB\nqueue b publish 1KiB\n"),
                HasSubstr("line 2: unknown scope 'queue'"));
    EXPECT_THAT(error_of("topic a send 1KiB\n"), HasSubstr("line 1: unknown direction 'send'"));
    EXPECT_THAT(error_of("topic a publish\n"),
                HasSubstr("expected 'SCOPE PATTERN DIRECTION RATE [burst SIZE]'"));
    EXPECT_THAT(error_of("topic a publish 1KiB burst\n"), HasSubstr("expected"));
    EXPECT_THAT(error_of("topic a publish 1KiB limit 2KiB\n"), HasSubstr("unknown field 'limit'"));
    EXPECT_THAT(error_of("topic a publish 0\n"), HasSubstr("the rate must be positive"));
    EXPECT_THAT(error_of("topic a publish 1KiB burst 0\n"),
                HasSubstr("the burst must be positive"));
    EXPECT_THAT(error_of("topic a publish 10XB\n"), HasSubstr("line 1"));
    EXPECT_THAT(error_of("topic a publish 2048GiB\n"), HasSubstr("above the limit"));
    EXPECT_THAT(error_of("topic a publish 1KiB\ntopic a publish 2KiB\n"),
                HasSubstr("line 2: a second topic publish rule for 'a'"));
    EXPECT_THAT(error_of("topic a\x01 publish 1KiB\n"), HasSubstr("control characters"));
}

TEST(QuotaPolicy, PatternsFollowTheNamingRulesOfTheirScope) {
    EXPECT_TRUE(QuotaPolicy::parse("topic Orders.EU_1-x publish 1KiB\n").ok());
    EXPECT_THAT(error_of("topic orders/eu publish 1KiB\n"),
                HasSubstr("'orders/eu' is not a topic name"));
    EXPECT_THAT(error_of("topic or*ders publish 1KiB\n"), HasSubstr("not a topic name"))
        << "'*' only at the end";
    EXPECT_THAT(error_of("principal Analytics fetch 1KiB\n"), HasSubstr("not a principal name"));
    EXPECT_THAT(error_of("principal " + std::string(65, 'a') + " fetch 1KiB\n"),
                HasSubstr("at most 64"));
    EXPECT_THAT(error_of("topic " + std::string(201, 'a') + " fetch 1KiB\n"),
                HasSubstr("at most 200"));
    // The same pattern in another direction or scope is a different rule.
    EXPECT_EQ(parsed("topic a publish 1KiB\ntopic a fetch 1KiB\nprincipal a fetch 1KiB\n").rules(),
              3U);
}

TEST(QuotaPolicy, OversizedInputIsRefusedBeforeParsing) {
    const std::string huge(kMaxQuotaPolicyBytes + 1, '#');
    EXPECT_THAT(error_of(huge), HasSubstr("above"));
}

}  // namespace
}  // namespace rivet::server
