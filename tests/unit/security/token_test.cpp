#include "security/token.hpp"

#include <set>
#include <string>

#include <gtest/gtest.h>

namespace rivet::security {
namespace {

TEST(Token, IsPrefixedBase64UrlOfThirtyTwoRandomBytes) {
    std::set<std::string> seen;
    for (int i = 0; i < 64; ++i) {
        const Result<std::string> token = generate_token();
        ASSERT_TRUE(token.ok());
        ASSERT_TRUE(token->starts_with(kTokenPrefix));
        const std::string body = token->substr(kTokenPrefix.size());
        EXPECT_EQ(body.size(), 43U);  // ceil(32 * 4 / 3), no padding
        EXPECT_EQ(body.find_first_not_of(
                      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"),
                  std::string::npos);
        EXPECT_TRUE(seen.insert(*token).second) << "repeated token";
    }
}

TEST(Token, Sha256MatchesTheKnownVector) {
    // FIPS 180-2 example: SHA-256("abc").
    const Result<Sha256> digest = sha256(as_bytes("abc"));
    ASSERT_TRUE(digest.ok());
    EXPECT_EQ(to_hex(*digest), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST(Token, HexRoundTripsAndRejectsAnythingElse) {
    const Sha256 digest = sha256(as_bytes("token")).value();
    const Result<Sha256> parsed = sha256_from_hex(to_hex(digest));
    ASSERT_TRUE(parsed.ok());
    EXPECT_TRUE(equal_digests(*parsed, digest));

    std::string upper = to_hex(digest);
    for (char& c : upper) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    }
    EXPECT_TRUE(sha256_from_hex(upper).ok());
    EXPECT_EQ(sha256_from_hex(to_hex(digest).substr(1)).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(sha256_from_hex(std::string(64, 'g')).code(), ErrorCode::invalid_argument);
}

TEST(Token, DigestsCompareByValue) {
    const Sha256 a = sha256(as_bytes("a")).value();
    Sha256 b = a;
    EXPECT_TRUE(equal_digests(a, b));
    b.back() ^= std::byte{1};
    EXPECT_FALSE(equal_digests(a, b));
}

}  // namespace
}  // namespace rivet::security
