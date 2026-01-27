#include "security/credentials.hpp"

#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace rivet::security {
namespace {

std::string digest_of(std::string_view token) {
    return to_hex(sha256(as_bytes(token)).value());
}

TEST(Credentials, FindsThePrincipalWhoseDigestMatches) {
    const std::string text = "[orders_service]\n"
                             "token_sha256 = \"" + digest_of("rvt_orders") + "\"\n"
                             "[auditor]\n"
                             "token_sha256 = \"" + digest_of("rvt_audit") + "\"\n"
                             "expires_at = \"2030-06-01T12:30:00Z\"\n";
    const Result<CredentialSet> set = CredentialSet::parse(text);
    ASSERT_TRUE(set.ok()) << set.error().to_string();
    EXPECT_EQ(set->size(), 2U);

    const Credential* orders = set->find(sha256(as_bytes("rvt_orders")).value());
    ASSERT_NE(orders, nullptr);
    EXPECT_EQ(orders->principal, "orders_service");
    EXPECT_FALSE(orders->expires_at_ms);

    const Credential* auditor = set->find(sha256(as_bytes("rvt_audit")).value());
    ASSERT_NE(auditor, nullptr);
    EXPECT_EQ(auditor->expires_at_ms, 1'906'547'400'000);

    EXPECT_EQ(set->find(sha256(as_bytes("rvt_guess")).value()), nullptr);
}

TEST(Credentials, RejectsEveryMalformedFile) {
    const std::string good = digest_of("t");
    const std::string other = digest_of("u");
    for (const std::string& text : std::vector<std::string>{
             std::string("[a]\nexpires_at = \"2030-01-01T00:00:00Z\"\n"),  // no digest
             "[a]\ntoken_sha256 = \"abc\"\n",                              // short digest
             "[a]\ntoken_sha256 = \"" + good + "\"\npassword = \"x\"\n",   // unknown key
             "[a]\ntoken_sha256 = \"" + good + "\"\n[b]\ntoken_sha256 = \"" + good + "\"\n",
             "[a]\ntoken_sha256 = \"" + good + "\"\ntoken_sha256 = \"" + other + "\"\n",
             "[a]\ntoken_sha256 = \"" + good + "\"\nexpires_at = \"2030-01-01\"\n",
             "[" + std::string(65, 'p') + "]\ntoken_sha256 = \"" + good + "\"\n",
             "token_sha256 = \"" + good + "\"\n",  // no section
         }) {
        const Result<CredentialSet> set = CredentialSet::parse(text);
        EXPECT_EQ(set.code(), ErrorCode::invalid_argument) << text;
    }
}

TEST(Credentials, ErrorsNameTheLine) {
    const Result<CredentialSet> set = CredentialSet::parse(
        "[a]\n\ntoken_sha256 = \"" + digest_of("t") + "\"\nexpires_at = \"soon\"\n");
    ASSERT_FALSE(set.ok());
    EXPECT_NE(set.error().message().find("line 4"), std::string::npos) << set.error().message();
}

TEST(UtcTimestamp, ParsesOnlyWholeSecondsInUtc) {
    EXPECT_EQ(parse_utc_timestamp("1970-01-01T00:00:00Z").value(), 0);
    EXPECT_EQ(parse_utc_timestamp("2000-02-29T23:59:59Z").value(), 951'868'799'000);
    for (const std::string_view bad :
         {"2001-02-29T00:00:00Z", "2030-13-01T00:00:00Z", "2030-01-01T24:00:00Z",
          "2030-01-01T00:00:00+01:00", "2030-01-01T00:00:00.5Z", "2030-01-01 00:00:00Z",
          "2030-01-01T00:00:00z", ""}) {
        EXPECT_EQ(parse_utc_timestamp(bad).code(), ErrorCode::invalid_argument) << bad;
    }
}

}  // namespace
}  // namespace rivet::security
