#include "base/bytes.hpp"

#include <cstdint>
#include <limits>

#include <gtest/gtest.h>

namespace rivet {
namespace {

TEST(ByteOrder, EncodesLittleEndianRegardlessOfHost) {
    std::byte buf[8];
    store_u32le(buf, 0x11223344U);
    EXPECT_EQ(buf[0], std::byte{0x44});
    EXPECT_EQ(buf[3], std::byte{0x11});
    EXPECT_EQ(load_u32le(buf), 0x11223344U);

    store_u64le(buf, 0x0102030405060708ULL);
    EXPECT_EQ(buf[0], std::byte{0x08});
    EXPECT_EQ(buf[7], std::byte{0x01});
    EXPECT_EQ(load_u64le(buf), 0x0102030405060708ULL);

    store_u16le(buf, 0xBEEF);
    EXPECT_EQ(buf[0], std::byte{0xEF});
    EXPECT_EQ(load_u16le(buf), 0xBEEF);
}

TEST(ByteWriterReader, RoundTripsEveryFieldKind) {
    Bytes buf;
    ByteWriter w(buf);
    w.u8(0xAB);
    w.u16(0xCDEF);
    w.u32(std::numeric_limits<std::uint32_t>::max());
    w.u64(0x8000000000000001ULL);
    w.i64(-42);
    w.boolean(true);
    w.string16("topic-a");
    w.bytes32(as_bytes("payload"));

    ByteReader r(buf);
    EXPECT_EQ(r.u8().value(), 0xAB);
    EXPECT_EQ(r.u16().value(), 0xCDEF);
    EXPECT_EQ(r.u32().value(), std::numeric_limits<std::uint32_t>::max());
    EXPECT_EQ(r.u64().value(), 0x8000000000000001ULL);
    EXPECT_EQ(r.i64().value(), -42);
    EXPECT_TRUE(r.boolean().value());
    EXPECT_EQ(r.string16(64).value(), "topic-a");
    EXPECT_EQ(as_string_view(r.bytes32(64).value()), "payload");
    EXPECT_TRUE(r.expect_end().ok());
}

TEST(ByteReader, TruncationReportsConfiguredCodeAndPosition) {
    const Bytes buf{std::byte{1}, std::byte{2}, std::byte{3}};
    ByteReader r(buf, ErrorCode::corrupt_data);
    ASSERT_TRUE(r.u16().ok());
    const Result<std::uint32_t> v = r.u32();
    ASSERT_FALSE(v.ok());
    EXPECT_EQ(v.code(), ErrorCode::corrupt_data);
    EXPECT_EQ(v.error().message(), "truncated input: need 4 bytes at offset 2, 1 available");
    // A failed read does not advance the cursor.
    EXPECT_EQ(r.position(), 2U);
    EXPECT_EQ(r.u8().value(), 3);
}

TEST(ByteReader, RejectsDeclaredLengthAboveLimitBeforeReading) {
    Bytes buf;
    ByteWriter w(buf);
    w.u32(0xFFFFFFF0U);  // a hostile length with no bytes behind it
    ByteReader r(buf, ErrorCode::protocol_error);
    const Result<ByteSpan> v = r.bytes32(1024);
    ASSERT_FALSE(v.ok());
    EXPECT_EQ(v.code(), ErrorCode::protocol_error);
    EXPECT_NE(v.error().message().find("exceeds limit 1024"), std::string::npos);
}

TEST(ByteReader, DeclaredLengthWithinLimitButBeyondInputIsTruncation) {
    Bytes buf;
    ByteWriter w(buf);
    w.u16(10);
    w.bytes(as_bytes("abc"));
    ByteReader r(buf);
    const Result<std::string_view> v = r.string16(100);
    ASSERT_FALSE(v.ok());
    EXPECT_NE(v.error().message().find("truncated"), std::string::npos);
}

TEST(ByteReader, InvalidBooleanIsRejected) {
    const Bytes buf{std::byte{2}};
    ByteReader r(buf);
    EXPECT_EQ(r.boolean().code(), ErrorCode::invalid_argument);
}

TEST(ByteReader, ExpectEndDetectsTrailingBytes) {
    const Bytes buf{std::byte{0}, std::byte{0}};
    ByteReader r(buf);
    ASSERT_TRUE(r.u8().ok());
    const Status s = r.expect_end();
    ASSERT_FALSE(s.ok());
    EXPECT_EQ(s.error().message(), "1 unexpected trailing bytes at offset 1");
    ASSERT_TRUE(r.skip(1).ok());
    EXPECT_TRUE(r.expect_end().ok());
    EXPECT_FALSE(r.skip(1).ok());
}

TEST(ByteWriter, ReserveAndPatch) {
    Bytes buf;
    ByteWriter w(buf);
    const std::size_t at = w.reserve(4);
    w.u8(7);
    w.patch_u32(at, 0xA1B2C3D4U);
    ByteReader r(buf);
    EXPECT_EQ(r.u32().value(), 0xA1B2C3D4U);
    EXPECT_EQ(r.u8().value(), 7);
}

TEST(ByteWriterDeathTest, PatchOutsideBufferAborts) {
    Bytes buf(2);
    ByteWriter w(buf);
    EXPECT_DEATH(w.patch_u32(0, 1), "patch_u32 outside written range");
}

}  // namespace
}  // namespace rivet
