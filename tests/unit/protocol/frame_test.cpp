#include "protocol/frame.hpp"

#include <cstdint>
#include <limits>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"

namespace rivet::protocol {
namespace {

constexpr std::uint32_t kU32Max = std::numeric_limits<std::uint32_t>::max();

// Fields of a header as raw wire values, so tests can build headers the
// encoder would refuse to produce.
struct RawHeader {
    ByteSpan magic = kFrameMagic;
    std::uint16_t version = kFrameVersion;
    std::uint16_t type = 1;
    std::uint32_t flags = 0;
    std::uint32_t payload_size = 0;
    std::uint64_t correlation_id = 1;
};

Bytes encode_raw(const RawHeader& h) {
    Bytes out;
    ByteWriter w(out);
    w.bytes(h.magic);
    w.u16(h.version);
    w.u16(h.type);
    w.u32(h.flags);
    w.u32(h.payload_size);
    w.u64(h.correlation_id);
    return out;
}

Result<FrameHeader> decode(const Bytes& bytes, std::uint32_t limit = kMaxPayloadSize) {
    return decode_frame_header(ByteSpan(bytes).first<kFrameHeaderSize>(), limit);
}

Bytes hex(std::initializer_list<unsigned> values) {
    Bytes out;
    for (const unsigned v : values) {
        out.push_back(static_cast<std::byte>(v));
    }
    return out;
}

Bytes encode_header(const FrameHeader& header) {
    Bytes out;
    ByteWriter w(out);
    EXPECT_TRUE(encode_frame_header(header, w).ok());
    return out;
}

TEST(FrameHeader, EncodesTheDocumentedLayout) {
    // The Hello request header from docs/contracts/wire-protocol.md section 4.3.
    EXPECT_EQ(encode_header({.type = MessageType::hello, .payload_size = 17, .correlation_id = 1}),
              hex({0x52, 0x49, 0x56, 0x54, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
                   0x11, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}));

    // Every field distinct, to pin offsets and byte order.
    EXPECT_EQ(encode_header({.type = static_cast<MessageType>(0x1234),
                             .flags = {.response = true},
                             .payload_size = 0x00ABCDEF,
                             .correlation_id = 0x0102030405060708ULL}),
              hex({0x52, 0x49, 0x56, 0x54, 0x01, 0x00, 0x34, 0x12, 0x01, 0x00, 0x00, 0x00,
                   0xEF, 0xCD, 0xAB, 0x00, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01}));
}

TEST(FrameHeader, RoundTripsEveryField) {
    const std::vector<FrameHeader> headers{
        {.type = MessageType::publish},
        {.type = MessageType::fetch, .flags = {.response = true}, .correlation_id = 7},
        {.type = MessageType::goodbye, .flags = {.response = true}, .payload_size = 1},
        {.type = static_cast<MessageType>(0xFFFF),
         .payload_size = kMaxPayloadSize,
         .correlation_id = std::numeric_limits<std::uint64_t>::max()},
    };
    for (const FrameHeader& header : headers) {
        const Bytes bytes = encode_header(header);
        ASSERT_EQ(bytes.size(), kFrameHeaderSize);
        const Result<FrameHeader> decoded = decode(bytes);
        ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
        EXPECT_EQ(*decoded, header);
    }
}

TEST(FrameHeader, EncodeRejectsPayloadSizeAboveHardMaximumAndWritesNothing) {
    Bytes out;
    ByteWriter w(out);
    const Status status = encode_frame_header({.payload_size = kMaxPayloadSize + 1}, w);
    EXPECT_EQ(status.code(), ErrorCode::resource_exhausted);
    EXPECT_TRUE(out.empty());
}

TEST(EncodeFrame, AppendsPayloadAfterHeader) {
    const Bytes payload = to_bytes("abc");
    const Result<Bytes> frame =
        encode_frame(MessageType::publish, {.response = false}, 42, ByteSpan(payload));
    ASSERT_TRUE(frame.ok());
    ASSERT_EQ(frame->size(), kFrameHeaderSize + payload.size());

    const Result<FrameHeader> header = decode(*frame);
    ASSERT_TRUE(header.ok());
    EXPECT_EQ(*header,
              (FrameHeader{.type = MessageType::publish, .payload_size = 3, .correlation_id = 42}));
    EXPECT_EQ(as_string_view(ByteSpan(*frame).subspan(kFrameHeaderSize)), "abc");
}

TEST(EncodeFrame, AcceptsExactlyTheHardMaximumAndRejectsOneMore) {
    const Bytes big(std::size_t{kMaxPayloadSize} + 1);

    const Result<Bytes> at_max = encode_frame(MessageType::fetch, {.response = true}, 1,
                                              ByteSpan(big).first(kMaxPayloadSize));
    ASSERT_TRUE(at_max.ok());
    EXPECT_EQ(at_max->size(), kFrameHeaderSize + kMaxPayloadSize);

    const Result<Bytes> over = encode_frame(MessageType::fetch, {.response = true}, 1, big);
    ASSERT_FALSE(over.ok());
    EXPECT_EQ(over.code(), ErrorCode::resource_exhausted);
}

TEST(DecodeFrameHeader, RejectsBadMagicWithProtocolError) {
    const Result<FrameHeader> decoded = decode(encode_raw({.magic = as_bytes("RIVX")}));
    ASSERT_FALSE(decoded.ok());
    EXPECT_EQ(decoded.code(), ErrorCode::protocol_error);
    EXPECT_NE(decoded.error().message().find("got 52 49 56 58"), std::string::npos);
}

TEST(DecodeFrameHeader, RejectsUnsupportedVersions) {
    for (const std::uint16_t version :
         {std::uint16_t{0}, std::uint16_t{2}, std::uint16_t{0xFFFF}}) {
        const Result<FrameHeader> decoded = decode(encode_raw({.version = version}));
        ASSERT_FALSE(decoded.ok()) << version;
        EXPECT_EQ(decoded.code(), ErrorCode::unsupported_version) << version;
    }
}

TEST(DecodeFrameHeader, RejectsEveryReservedFlagBit) {
    ASSERT_TRUE(decode(encode_raw({.flags = FrameFlags::kResponseBit})).ok());
    for (unsigned bit = 1; bit < 32; ++bit) {
        const Result<FrameHeader> decoded = decode(encode_raw({.flags = 1U << bit}));
        ASSERT_FALSE(decoded.ok()) << bit;
        EXPECT_EQ(decoded.code(), ErrorCode::protocol_error) << bit;
    }
}

TEST(DecodeFrameHeader, ReportsTheFirstFailureInContractOrder) {
    // magic, then version, then flags, then payload size.
    EXPECT_EQ(decode(encode_raw({.magic = as_bytes("HTTP"),
                                 .version = 9,
                                 .flags = 0x80000000U,
                                 .payload_size = kU32Max}))
                  .code(),
              ErrorCode::protocol_error);
    EXPECT_EQ(
        decode(encode_raw({.version = 9, .flags = 0x80000000U, .payload_size = kU32Max})).code(),
        ErrorCode::unsupported_version);
    const Result<FrameHeader> bad_flags =
        decode(encode_raw({.flags = 0x80000000U, .payload_size = kU32Max}));
    EXPECT_EQ(bad_flags.code(), ErrorCode::protocol_error);
    EXPECT_NE(bad_flags.error().message().find("flag"), std::string::npos);
}

TEST(DecodeFrameHeader, EnforcesTheReceiverLimitExactly) {
    constexpr std::uint32_t kLimit = 1000;
    ASSERT_TRUE(decode(encode_raw({.payload_size = kLimit}), kLimit).ok());
    const Result<FrameHeader> over = decode(encode_raw({.payload_size = kLimit + 1}), kLimit);
    ASSERT_FALSE(over.ok());
    EXPECT_EQ(over.code(), ErrorCode::resource_exhausted);
    EXPECT_NE(over.error().message().find("limit of 1000 bytes"), std::string::npos);
}

TEST(DecodeFrameHeader, HardMaximumAppliesWhateverLimitTheCallerPasses) {
    ASSERT_TRUE(decode(encode_raw({.payload_size = kMaxPayloadSize}), kU32Max).ok());
    for (const std::uint32_t declared : {kMaxPayloadSize + 1, kU32Max}) {
        EXPECT_EQ(decode(encode_raw({.payload_size = declared}), kU32Max).code(),
                  ErrorCode::resource_exhausted)
            << declared;
    }
}

TEST(DecodeFrameHeader, PassesUnknownMessageTypesThrough) {
    for (const std::uint16_t type : {std::uint16_t{0}, std::uint16_t{4}, std::uint16_t{0xFFFF}}) {
        const Result<FrameHeader> decoded = decode(encode_raw({.type = type}));
        ASSERT_TRUE(decoded.ok()) << type;
        EXPECT_EQ(static_cast<std::uint16_t>(decoded->type), type);
        EXPECT_EQ(to_string(decoded->type), "unknown");
    }
}

TEST(ValidateFrameHeaderPrefix, FailsOnTheFirstByteThatCannotStartAHeader) {
    EXPECT_TRUE(validate_frame_header_prefix({}).ok());
    EXPECT_TRUE(validate_frame_header_prefix(as_bytes("R")).ok());
    EXPECT_TRUE(validate_frame_header_prefix(as_bytes("RIV")).ok());

    const Status http = validate_frame_header_prefix(as_bytes("G"));
    EXPECT_EQ(http.code(), ErrorCode::protocol_error);
    EXPECT_NE(http.error().message().find("got 47"), std::string::npos);
    EXPECT_EQ(validate_frame_header_prefix(as_bytes("RIVX")).code(), ErrorCode::protocol_error);

    const Bytes header = encode_raw({.version = 2});
    // One version byte is not enough to judge the version.
    EXPECT_TRUE(validate_frame_header_prefix(ByteSpan(header).first(5)).ok());
    EXPECT_EQ(validate_frame_header_prefix(ByteSpan(header).first(6)).code(),
              ErrorCode::unsupported_version);
}

TEST(MessageType, ValuesAndNamesAreFrozen) {
    struct Entry {
        MessageType type;
        std::uint16_t value;
        std::string_view name;
    };
    const std::vector<Entry> registry{
        {MessageType::hello, 1, "hello"},
        {MessageType::authenticate, 2, "authenticate"},
        {MessageType::goodbye, 3, "goodbye"},
        {MessageType::create_topic, 10, "create_topic"},
        {MessageType::delete_topic, 11, "delete_topic"},
        {MessageType::describe_topic, 12, "describe_topic"},
        {MessageType::list_topics, 13, "list_topics"},
        {MessageType::publish, 20, "publish"},
        {MessageType::fetch, 21, "fetch"},
        {MessageType::list_offsets, 22, "list_offsets"},
        {MessageType::join_group, 30, "join_group"},
        {MessageType::heartbeat, 31, "heartbeat"},
        {MessageType::commit_offsets, 32, "commit_offsets"},
        {MessageType::fetch_committed_offsets, 33, "fetch_committed_offsets"},
        {MessageType::leave_group, 34, "leave_group"},
        {MessageType::server_status, 40, "server_status"},
    };
    for (const Entry& entry : registry) {
        EXPECT_EQ(static_cast<std::uint16_t>(entry.type), entry.value) << entry.name;
        EXPECT_EQ(to_string(entry.type), entry.name);
    }
}

}  // namespace
}  // namespace rivet::protocol
