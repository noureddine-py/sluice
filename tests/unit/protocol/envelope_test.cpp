#include "protocol/envelope.hpp"

#include <cstdint>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"
#include "protocol/frame.hpp"
#include "protocol/frame_decoder.hpp"

namespace rivet::protocol {
namespace {

using test::hex;

Bytes error_payload(const Error& error) {
    Bytes out;
    ByteWriter w(out);
    encode_error_envelope(error, w);
    return out;
}

// An envelope with arbitrary wire values, including ones the encoder refuses.
Bytes raw_envelope(std::uint16_t code, std::string_view message, std::string_view body = {}) {
    Bytes out;
    ByteWriter w(out);
    w.u16(code);
    w.string16(message);
    w.bytes(as_bytes(body));
    return out;
}

TEST(ResponseEnvelope, OkEnvelopePrecedesTheBodyAndTheBodyAliasesThePayload) {
    Bytes payload;
    ByteWriter w(payload);
    encode_ok_envelope(w);
    w.bytes(as_bytes("xyz"));
    EXPECT_EQ(payload, hex({0x00, 0x00, 0x00, 0x00, 'x', 'y', 'z'}));

    const Result<ResponseEnvelope> envelope = decode_response_envelope(payload);
    ASSERT_TRUE(envelope.ok()) << envelope.error().to_string();
    EXPECT_TRUE(envelope->status.ok());
    EXPECT_EQ(as_string_view(envelope->body), "xyz");
    EXPECT_EQ(envelope->body.data(), payload.data() + 4);
}

TEST(ResponseEnvelope, OkEnvelopeMayHaveAnEmptyBody) {
    Bytes payload;
    ByteWriter w(payload);
    encode_ok_envelope(w);
    const Result<ResponseEnvelope> envelope = decode_response_envelope(payload);
    ASSERT_TRUE(envelope.ok());
    EXPECT_TRUE(envelope->status.ok());
    EXPECT_TRUE(envelope->body.empty());
}

TEST(ResponseEnvelope, ErrorEnvelopeRoundTripsCodeAndMessage) {
    for (const ErrorCode code : {ErrorCode::invalid_argument, ErrorCode::unknown_topic,
                                 ErrorCode::protocol_error, ErrorCode::unsupported}) {
        for (const std::string_view message : {std::string_view(), std::string_view("why")}) {
            const Bytes payload = error_payload(Error(code, std::string(message)));
            const Result<ResponseEnvelope> envelope = decode_response_envelope(payload);
            ASSERT_TRUE(envelope.ok()) << envelope.error().to_string();
            ASSERT_FALSE(envelope->status.ok());
            EXPECT_EQ(envelope->status.code(), code);
            EXPECT_EQ(envelope->status.error().message(), message);
            EXPECT_TRUE(envelope->body.empty());
        }
    }
}

TEST(ResponseEnvelope, ErrorEnvelopeLayout) {
    EXPECT_EQ(error_payload(Error(ErrorCode::unsupported, "no")),
              hex({0x0A, 0x00, 0x02, 0x00, 'n', 'o'}));
}

TEST(ResponseEnvelope, PreservesErrorCodesThisBuildDoesNotKnow) {
    const Result<ResponseEnvelope> envelope = decode_response_envelope(raw_envelope(999, "new"));
    ASSERT_TRUE(envelope.ok());
    EXPECT_EQ(static_cast<std::uint16_t>(envelope->status.code()), 999);
    EXPECT_EQ(to_string(envelope->status.code()), "unknown_error");
}

TEST(ResponseEnvelope, RejectsABodyAfterAnError) {
    const Result<ResponseEnvelope> envelope =
        decode_response_envelope(raw_envelope(2, "missing", "body"));
    ASSERT_FALSE(envelope.ok());
    EXPECT_EQ(envelope.code(), ErrorCode::protocol_error);
}

TEST(ResponseEnvelope, RejectsASuccessCarryingAMessage) {
    EXPECT_EQ(decode_response_envelope(raw_envelope(0, "but")).code(), ErrorCode::protocol_error);
}

TEST(ResponseEnvelope, RejectsEveryTruncation) {
    const Bytes payload = raw_envelope(11, "abc");
    for (std::size_t size = 0; size < payload.size(); ++size) {
        EXPECT_EQ(decode_response_envelope(ByteSpan(payload).first(size)).code(),
                  ErrorCode::protocol_error)
            << size;
    }
}

TEST(ResponseEnvelope, EnforcesTheMessageLimitOnDecode) {
    const std::string at_limit(kMaxErrorMessageSize, 'm');
    EXPECT_TRUE(decode_response_envelope(raw_envelope(11, at_limit)).ok());
    EXPECT_EQ(decode_response_envelope(raw_envelope(11, at_limit + "m")).code(),
              ErrorCode::protocol_error);
}

TEST(ResponseEnvelope, EncoderTruncatesLongMessagesOnACodePointBoundary) {
    struct Case {
        std::string message;
        std::size_t kept;
    };
    const std::size_t limit = kMaxErrorMessageSize;
    const Case cases[] = {
        {std::string(limit, 'a'), limit},
        {std::string(limit, 'a') + "b", limit},
        {std::string(limit - 1, 'a') + "\xC3\xA9", limit - 1},           // U+00E9, 2 bytes
        {std::string(limit - 2, 'a') + "\xE2\x82\xAC", limit - 2},       // U+20AC, 3 bytes
        {std::string(limit - 3, 'a') + "\xF0\x9F\x98\x80", limit - 3},   // U+1F600, 4 bytes
        {std::string(limit - 2, 'a') + "\xC3\xA9" + "\xC3\xA9", limit},  // ends on a boundary
    };
    for (const Case& c : cases) {
        const Result<ResponseEnvelope> envelope =
            decode_response_envelope(error_payload(Error(ErrorCode::internal, c.message)));
        ASSERT_TRUE(envelope.ok()) << c.message.size();
        EXPECT_EQ(envelope->status.error().message(), c.message.substr(0, c.kept))
            << c.message.size();
    }
}

TEST(ResponseEnvelopeDeathTest, AnErrorEnvelopeCannotCarryOk) {
    Bytes out;
    ByteWriter w(out);
    EXPECT_DEATH(encode_error_envelope(Error(ErrorCode::ok, "fine"), w),
                 "error envelope with an ok code");
}

TEST(Goodbye, IsAnUnsolicitedResponseCarryingAnErrorEnvelope) {
    const Bytes payload = error_payload(Error(ErrorCode::unavailable, "shutting down"));
    const Result<Bytes> frame = encode_frame(MessageType::goodbye, {.response = true}, 0, payload);
    ASSERT_TRUE(frame.ok());

    FrameDecoder decoder;
    ByteSpan input(*frame);
    Result<std::optional<Frame>> decoded = decoder.next(input);
    ASSERT_TRUE(decoded.ok());
    ASSERT_TRUE(decoded->has_value());
    const Frame& goodbye = **decoded;
    EXPECT_EQ(goodbye.header.type, MessageType::goodbye);
    EXPECT_TRUE(goodbye.header.flags.response);
    EXPECT_EQ(goodbye.header.correlation_id, 0U);

    const Result<ResponseEnvelope> envelope = decode_response_envelope(goodbye.payload);
    ASSERT_TRUE(envelope.ok());
    EXPECT_EQ(envelope->status.code(), ErrorCode::unavailable);
    EXPECT_EQ(envelope->status.error().message(), "shutting down");
}

}  // namespace
}  // namespace rivet::protocol
