#include "protocol/auth_messages.hpp"

#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"
#include "message_samples.hpp"

namespace rivet::protocol {
namespace {

using test::hex;
using test::sample;
using test::Sample;

std::vector<Sample> valid_samples() {
    return {
        sample("request",
               AuthenticateRequest{.mechanism = "token", .credential = to_bytes("s3cret")}),
        sample("request with empty fields", AuthenticateRequest{}),
        sample("response", AuthenticateResponse{.principal = "svc-orders"}),
        sample("response with empty principal", AuthenticateResponse{}),
    };
}

test::LimitTable limits() {
    test::LimitTable table;
    table.add("mechanism", kMaxMechanismSize, [](std::size_t n) {
        return AuthenticateRequest{.mechanism = std::string(n, 'm'), .credential = {}};
    });
    table.add("credential", kMaxCredentialSize, [](std::size_t n) {
        return AuthenticateRequest{.mechanism = "token", .credential = Bytes(n, std::byte{0x5A})};
    });
    table.add("principal", kMaxPrincipalSize,
              [](std::size_t n) { return AuthenticateResponse{.principal = std::string(n, 'p')}; });
    return table;
}

TEST(AuthenticateMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
    test::expect_round_trips(limits().at_limit);
}

TEST(AuthenticateMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
}

TEST(AuthenticateMessages, EveryLimitAdmitsExactlyItsValue) {
    test::expect_rejected(limits().over_limit);
}

TEST(AuthenticateMessages, RequestLayout) {
    Bytes body;
    ByteWriter w(body);
    AuthenticateRequest{.mechanism = "token", .credential = hex({0xAA, 0xBB, 0xCC})}.encode(w);
    EXPECT_EQ(body,
              hex({0x05, 0x00, 't', 'o', 'k', 'e', 'n', 0x03, 0x00, 0x00, 0x00, 0xAA, 0xBB, 0xCC}));
}

TEST(AuthenticateMessages, ErrorsNeverEchoTheCredential) {
    const AuthenticateRequest request{
        .mechanism = "token", .credential = to_bytes(std::string(kMaxCredentialSize + 1, 'S'))};
    const Status invalid = request.validate();
    ASSERT_FALSE(invalid.ok());
    EXPECT_EQ(invalid.error().message().find("SSSS"), std::string::npos);

    Bytes body;
    ByteWriter w(body);
    request.encode(w);
    const Result<AuthenticateRequest> decoded = AuthenticateRequest::decode(body);
    ASSERT_FALSE(decoded.ok());
    EXPECT_EQ(decoded.error().message().find("SSSS"), std::string::npos);
}

}  // namespace
}  // namespace rivet::protocol
