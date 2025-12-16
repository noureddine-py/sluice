#include <random>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/crc32c.hpp"
#include "record/batch_builder.hpp"
#include "record/batch_format.hpp"

namespace rivet::record {
namespace {

constexpr ErrorCode kWire = ErrorCode::protocol_error;

void reseal(Bytes& batch) {
    store_u32le(
        batch.data() + kCrcFieldOffset,
        crc32c(ByteSpan(batch).subspan(kCrcCoverageStart, batch.size() - kCrcCoverageStart)));
}

std::vector<std::string> compressible_values(int n) {
    std::vector<std::string> out;
    for (int i = 0; i < n; ++i) {
        out.push_back("{\"event\":\"order_created\",\"customer\":\"c-" + std::to_string(i % 7)
                      + "\",\"amount\":100,\"currency\":\"EUR\",\"note\":\"" + std::string(120, 'x')
                      + "\"}");
    }
    return out;
}

Bytes build(const std::vector<std::string>& values, Compression compression) {
    BatchBuilder b(BatchLimits{}, compression);
    std::int64_t ts = 10;
    for (const std::string& v : values) {
        EXPECT_TRUE(b.add({.value = as_bytes(v), .timestamp_ms = ts++}).ok());
    }
    return b.finish(7);
}

std::vector<std::string> values_of(ByteSpan batch, const BatchHeader& h) {
    std::vector<std::string> out;
    RecordIterator it(batch, h);
    while (auto rec = it.next().value()) {
        out.push_back(to_string(rec->value));
    }
    return out;
}

TEST(Compression, CompressibleBatchShrinksAndRoundTrips) {
    const auto values = compressible_values(200);
    const Bytes plain = build(values, Compression::none);
    const Bytes packed = build(values, Compression::zstd);
    EXPECT_LT(packed.size() * 4, plain.size()) << "repetitive JSON compresses well";

    const auto h = validate_batch(packed, BatchLimits{}, kWire);
    ASSERT_TRUE(h.ok()) << h.error().to_string();
    EXPECT_EQ(h->compression(), Compression::zstd);
    EXPECT_EQ(h->record_count, 200U);
    EXPECT_EQ(h->base_offset, 7U);
    EXPECT_EQ(values_of(packed, *h), values);
}

TEST(Compression, IncompressibleBatchIsSentUncompressed) {
    std::mt19937_64 rng(99);
    std::vector<std::string> values;
    // One record of random bytes: nothing repeats, not even record framing,
    // so zstd cannot win and the builder must fall back.
    for (int i = 0; i < 1; ++i) {
        std::string v(4000, '\0');
        for (char& c : v) {
            c = static_cast<char>(rng() & 0xFF);
        }
        values.push_back(v);
    }
    const Bytes batch = build(values, Compression::zstd);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_TRUE(h.ok());
    EXPECT_EQ(h->compression(), Compression::none);
    EXPECT_EQ(values_of(batch, *h), values);
}

TEST(Compression, BaseOffsetRewriteKeepsCompressedBatchValid) {
    Bytes batch = build(compressible_values(50), Compression::zstd);
    assign_base_offset(batch, 5000);
    const auto h = validate_batch(batch, BatchLimits{}, ErrorCode::corrupt_data);
    ASSERT_TRUE(h.ok()) << h.error().to_string();
    EXPECT_EQ(h->base_offset, 5000U);
    RecordIterator it(batch, *h);
    EXPECT_EQ(it.next().value()->offset, 5000U);
}

TEST(Compression, DeclaredSizeMustMatchTheFrame) {
    Bytes batch = build(compressible_values(50), Compression::zstd);
    const std::uint32_t real = load_u32le(batch.data() + kBatchHeaderSize);
    store_u32le(batch.data() + kBatchHeaderSize, real - 1);
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_EQ(h.code(), kWire);
    EXPECT_NE(h.error().message().find("one zstd frame"), std::string::npos);
}

TEST(Compression, DecompressedSizeIsBoundedBeforeAllocation) {
    Bytes batch = build(compressible_values(50), Compression::zstd);
    BatchLimits small;
    small.max_uncompressed_bytes = 1024;
    EXPECT_EQ(validate_batch(batch, small, kWire).code(), ErrorCode::record_too_large);
    // A hostile declared size far above the cap is refused without decompressing.
    store_u32le(batch.data() + kBatchHeaderSize, 0xFFFFFFFFU);
    reseal(batch);
    const auto h = decode_batch_header(batch, BatchLimits::kMaxBatchBytesCap, kWire).value();
    EXPECT_EQ(
        decompress_records(batch, h, BatchLimits::kMaxUncompressedBytesCap, ErrorCode::corrupt_data)
            .code(),
        ErrorCode::corrupt_data);
}

TEST(Compression, TrailingBytesAfterTheFrameAreRejected) {
    Bytes batch = build(compressible_values(50), Compression::zstd);
    batch.insert(batch.end(), {std::byte{1}, std::byte{2}, std::byte{3}});
    store_u32le(batch.data() + 4, static_cast<std::uint32_t>(batch.size()));
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    ASSERT_FALSE(h.ok());
    EXPECT_NE(h.error().message().find("after its frame"), std::string::npos);
}

TEST(Compression, DamagedFrameIsDetected) {
    Bytes batch = build(compressible_values(80), Compression::zstd);
    batch[batch.size() / 2] ^= std::byte{0x55};
    EXPECT_FALSE(validate_batch(batch, BatchLimits{}, kWire).ok()) << "the checksum catches it";
    reseal(batch);
    const auto h = validate_batch(batch, BatchLimits{}, kWire);
    EXPECT_FALSE(h.ok()) << "and with a forged checksum, decompression or parsing does";
}

TEST(Compression, UnknownCodecIsUnsupported) {
    Bytes batch = build(compressible_values(5), Compression::zstd);
    store_u16le(batch.data() + 14, 0x0003);
    reseal(batch);
    EXPECT_EQ(validate_batch(batch, BatchLimits{}, kWire).code(), ErrorCode::unsupported);
}

}  // namespace
}  // namespace rivet::record
