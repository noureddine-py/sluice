#include "storage/offset_index.hpp"

#include <gtest/gtest.h>

namespace rivet::storage {
namespace {

// Builds an index over batches of `batch_bytes` each, one record per batch.
OffsetIndex index_with_batches(std::uint64_t base, int batches, std::uint32_t batch_bytes,
                               std::uint32_t interval) {
    OffsetIndex index(base, interval);
    std::uint32_t pos = 32;
    for (int i = 0; i < batches; ++i) {
        index.on_batch(base + static_cast<std::uint64_t>(i), pos, batch_bytes, 100 + i);
        pos += batch_bytes;
    }
    return index;
}

TEST(OffsetIndex, FirstBatchAlwaysIndexedThenEveryInterval) {
    const OffsetIndex index = index_with_batches(1000, 10, 100, 250);
    // Entries at batches 0, 3, 6, 9: an entry is due once >= 250 bytes have
    // been appended since the previous one.
    ASSERT_EQ(index.entries().size(), 4U);
    EXPECT_EQ(index.entries()[0], (IndexEntry{0, 32, 100}));
    EXPECT_EQ(index.entries()[1], (IndexEntry{3, 332, 103}));
    EXPECT_EQ(index.entries()[3].relative_offset, 9U);
    EXPECT_EQ(index.max_timestamp_ms(), 109);
}

TEST(OffsetIndex, FloorFindsLastEntryAtOrBeforeOffset) {
    const OffsetIndex index = index_with_batches(1000, 10, 100, 250);
    EXPECT_FALSE(index.floor(999).has_value()) << "before the segment";
    EXPECT_EQ(index.floor(1000)->relative_offset, 0U);
    EXPECT_EQ(index.floor(1002)->relative_offset, 0U);
    EXPECT_EQ(index.floor(1003)->relative_offset, 3U);
    EXPECT_EQ(index.floor(1008)->relative_offset, 6U);
    EXPECT_EQ(index.floor(5000)->relative_offset, 9U);
    EXPECT_FALSE(OffsetIndex(0, 4096).floor(0).has_value()) << "empty index";
}

TEST(OffsetIndex, TimestampScanStartIsConservative) {
    const OffsetIndex index = index_with_batches(0, 10, 100, 250);
    // Running maxima at entries: 100 (batch 0), 103, 106, 109.
    EXPECT_EQ(index.scan_start_for_timestamp(50)->relative_offset, 0U);
    EXPECT_EQ(index.scan_start_for_timestamp(100)->relative_offset, 0U);
    EXPECT_EQ(index.scan_start_for_timestamp(104)->relative_offset, 3U);
    EXPECT_EQ(index.scan_start_for_timestamp(106)->relative_offset, 3U);
    // Beyond every indexed maximum: scan from the last entry, since unindexed
    // batches after it may still reach the timestamp.
    EXPECT_EQ(index.scan_start_for_timestamp(10'000)->relative_offset, 9U);
}

TEST(OffsetIndex, EncodeDecodeRoundTrip) {
    const OffsetIndex index = index_with_batches(77, 20, 64, 100);
    const Bytes encoded = index.encode(5000);
    const auto decoded = OffsetIndex::decode(encoded, 77, 5000, 100);
    ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
    EXPECT_EQ(decoded->entries(), index.entries());
    EXPECT_EQ(decoded->max_timestamp_ms(), index.entries().back().max_timestamp_ms);
}

TEST(OffsetIndex, DecodeRejectsAnythingInconsistent) {
    const OffsetIndex index = index_with_batches(77, 20, 64, 100);
    const Bytes good = index.encode(5000);

    EXPECT_EQ(OffsetIndex::decode(good, 78, 5000, 100).code(), ErrorCode::corrupt_data)
        << "base offset mismatch";
    EXPECT_EQ(OffsetIndex::decode(good, 77, 5001, 100).code(), ErrorCode::corrupt_data)
        << "segment size changed since the index was written";
    EXPECT_EQ(OffsetIndex::decode(ByteSpan(good).first(20), 77, 5000, 100).code(),
              ErrorCode::corrupt_data);
    EXPECT_EQ(OffsetIndex::decode(ByteSpan(good).first(good.size() - 1), 77, 5000, 100).code(),
              ErrorCode::corrupt_data);

    Bytes flipped_entry = good;
    flipped_entry.back() ^= std::byte{1};
    EXPECT_NE(OffsetIndex::decode(flipped_entry, 77, 5000, 100)
                  .error()
                  .message()
                  .find("entries checksum"),
              std::string::npos);

    Bytes flipped_header = good;
    flipped_header[9] ^= std::byte{1};
    EXPECT_NE(OffsetIndex::decode(flipped_header, 77, 5000, 100)
                  .error()
                  .message()
                  .find("header checksum"),
              std::string::npos);

    EXPECT_EQ(OffsetIndex::decode(good, 77, 200, 100).code(), ErrorCode::corrupt_data)
        << "entries beyond a smaller segment";
}

TEST(OffsetIndex, DecodeRejectsUnsupportedVersion) {
    Bytes encoded = index_with_batches(0, 1, 64, 100).encode(100);
    store_u16le(encoded.data() + 4, 9);
    EXPECT_EQ(OffsetIndex::decode(encoded, 0, 100, 100).code(), ErrorCode::unsupported_format);
}

}  // namespace
}  // namespace rivet::storage
