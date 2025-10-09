#include "protocol/body_codec.hpp"

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "allocation_probe.hpp"
#include "base/bytes.hpp"
#include "frame_builders.hpp"

namespace rivet::protocol {
namespace {

using test::hex;

enum class Colour : std::uint8_t { red = 1, green = 2, blue = 3 };

Bytes with_count(std::uint32_t count, std::size_t trailing_bytes) {
    Bytes out;
    ByteWriter w(out);
    w.u32(count);
    out.resize(out.size() + trailing_bytes);
    return out;
}

TEST(BodyCodec, ReadCountAcceptsWhatTheRemainingBytesCanHold) {
    const Bytes body = with_count(3, 12);
    ByteReader in(body, ErrorCode::protocol_error);
    const Result<std::uint32_t> count = body::read_count(in, 10, 4);
    ASSERT_TRUE(count.ok()) << count.error().to_string();
    EXPECT_EQ(*count, 3U);
}

TEST(BodyCodec, ReadCountRejectsCountsAboveTheLimit) {
    const Bytes body = with_count(11, 11 * 4);
    ByteReader in(body, ErrorCode::protocol_error);
    const Result<std::uint32_t> count = body::read_count(in, 10, 4);
    ASSERT_FALSE(count.ok());
    EXPECT_EQ(count.code(), ErrorCode::protocol_error);
    EXPECT_NE(count.error().message().find("exceeds the limit of 10"), std::string::npos);
}

TEST(BodyCodec, ReadCountRejectsCountsTheRemainingBytesCannotHold) {
    for (const std::uint32_t declared :
         {std::uint32_t{4}, std::uint32_t{10}, std::numeric_limits<std::uint32_t>::max()}) {
        const Bytes body = with_count(declared, 15);  // room for 3 elements of 4 bytes
        ByteReader in(body, ErrorCode::protocol_error);
        const Result<std::uint32_t> count =
            body::read_count(in, std::numeric_limits<std::uint32_t>::max(), 4);
        ASSERT_FALSE(count.ok()) << declared;
        EXPECT_EQ(count.code(), ErrorCode::protocol_error);
        EXPECT_NE(count.error().message().find("cannot fit"), std::string::npos);
    }
}

TEST(BodyCodec, HostileListCountsAreRejectedBeforeAllocating) {
    {
        // Positive control: a direct call, which unlike a new-expression the
        // compiler may not elide, is seen by the probe.
        const test::LargestAllocation probe;
        void* p = ::operator new(4096);
        ::operator delete(p);
        ASSERT_GE(probe.bytes(), 4096U);
    }
    const Bytes body = with_count(std::numeric_limits<std::uint32_t>::max(), 64);
    ByteReader in(body, ErrorCode::protocol_error);
    const test::LargestAllocation probe;
    const Result<std::vector<std::uint64_t>> list = body::read_list<std::uint64_t>(
        in, std::numeric_limits<std::uint32_t>::max(), 8, [](ByteReader& r) { return r.u64(); });
    EXPECT_EQ(list.code(), ErrorCode::protocol_error);
    EXPECT_LT(probe.bytes(), 512U);
}

TEST(BodyCodec, ListsRoundTrip) {
    const std::vector<std::uint32_t> values{7, 0, std::numeric_limits<std::uint32_t>::max()};
    Bytes out;
    ByteWriter w(out);
    body::write_list(w, values, [](ByteWriter& o, std::uint32_t v) { o.u32(v); });
    EXPECT_EQ(out.size(), 4U + 3U * 4U);

    ByteReader in(out, ErrorCode::protocol_error);
    const Result<std::vector<std::uint32_t>> decoded =
        body::read_list<std::uint32_t>(in, 3, 4, [](ByteReader& r) { return r.u32(); });
    ASSERT_TRUE(decoded.ok());
    EXPECT_EQ(*decoded, values);
    EXPECT_EQ(in.remaining(), 0U);
}

TEST(BodyCodec, OptionalsUseAPresenceByte) {
    Bytes out;
    ByteWriter w(out);
    const auto write_u16 = [](ByteWriter& o, std::uint16_t v) { o.u16(v); };
    body::write_optional(w, std::optional<std::uint16_t>(), write_u16);
    body::write_optional(w, std::optional<std::uint16_t>(0x0102), write_u16);
    EXPECT_EQ(out, hex({0x00, 0x01, 0x02, 0x01}));

    ByteReader in(out, ErrorCode::protocol_error);
    const auto read_u16 = [](ByteReader& r) { return r.u16(); };
    EXPECT_EQ(body::read_optional<std::uint16_t>(in, read_u16).value(), std::nullopt);
    EXPECT_EQ(body::read_optional<std::uint16_t>(in, read_u16).value(), 0x0102);

    const Bytes bad_presence = hex({0x02, 0x00, 0x00});
    ByteReader bad(bad_presence, ErrorCode::protocol_error);
    EXPECT_EQ(body::read_optional<std::uint16_t>(bad, read_u16).code(), ErrorCode::protocol_error);
}

TEST(BodyCodec, EnumsAreNumberedFromOne) {
    EXPECT_TRUE(body::check_enum("colour", Colour::red, Colour::blue).ok());
    EXPECT_TRUE(body::check_enum("colour", Colour::blue, Colour::blue).ok());
    for (const std::uint8_t raw : {std::uint8_t{0}, std::uint8_t{4}, std::uint8_t{0xFF}}) {
        const Status status = body::check_enum("colour", static_cast<Colour>(raw), Colour::blue);
        EXPECT_EQ(status.code(), ErrorCode::invalid_argument) << unsigned{raw};
    }
}

TEST(BodyCodec, SetsMustBeStrictlyAscending) {
    const auto identity = [](const std::string& s) -> const std::string& { return s; };
    EXPECT_TRUE(body::check_strictly_ascending("names", std::vector<std::string>{}, identity).ok());
    EXPECT_TRUE(
        body::check_strictly_ascending("names", std::vector<std::string>{"a", "ab", "b"}, identity)
            .ok());
    // Byte-wise order: 'Z' (0x5A) sorts before 'a' (0x61), and 0xC3 after both.
    EXPECT_TRUE(body::check_strictly_ascending(
                    "names", std::vector<std::string>{"Z", "a", "\xC3\xA9"}, identity)
                    .ok());

    const Status duplicate =
        body::check_strictly_ascending("names", std::vector<std::string>{"a", "a"}, identity);
    EXPECT_EQ(duplicate.code(), ErrorCode::invalid_argument);
    EXPECT_NE(duplicate.error().message().find("entry 1 does not follow entry 0"),
              std::string::npos);
    EXPECT_EQ(body::check_strictly_ascending("names", std::vector<std::string>{"b", "a"}, identity)
                  .code(),
              ErrorCode::invalid_argument);
}

TEST(BodyCodec, SizeAndCountChecksAllowExactlyTheLimit) {
    EXPECT_TRUE(body::check_size("name", 200, 200).ok());
    EXPECT_EQ(body::check_size("name", 201, 200).code(), ErrorCode::invalid_argument);
    EXPECT_TRUE(body::check_count("entries", 10, 10).ok());
    EXPECT_EQ(body::check_count("entries", 11, 10).code(), ErrorCode::invalid_argument);
}

TEST(EmptyResponse, DecodesOnlyAnEmptyBody) {
    Bytes out;
    ByteWriter w(out);
    EmptyResponse{}.encode(w);
    EXPECT_TRUE(out.empty());
    EXPECT_TRUE(EmptyResponse::decode(out).ok());
    EXPECT_EQ(EmptyResponse::decode(hex({0x00})).code(), ErrorCode::protocol_error);
}

}  // namespace
}  // namespace rivet::protocol
