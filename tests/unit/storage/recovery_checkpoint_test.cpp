// The recovery checkpoint codec (ADR 0007) and resuming an index from one.

#include "storage/recovery_checkpoint.hpp"

#include <gtest/gtest.h>

#include "storage/offset_index.hpp"

namespace rivet::storage {
namespace {

RecoveryCheckpoint sample() {
    return RecoveryCheckpoint{
        .base_offset = 500,
        .durable_size = 9000,
        .next_offset = 560,
        .index = {{.relative_offset = 0, .position = 32, .max_timestamp_ms = 10},
                  {.relative_offset = 20, .position = 4200, .max_timestamp_ms = 15},
                  {.relative_offset = 41, .position = 8400, .max_timestamp_ms = 15}},
        .producers = {{.producer = {.producer_id = 7, .producer_epoch = 1, .base_sequence = 3},
                       .base_offset = 530,
                       .record_count = 5},
                      {.producer = {.producer_id = 9, .producer_epoch = 0, .base_sequence = 0},
                       .base_offset = 550,
                       .record_count = 10}}};
}

TEST(RecoveryCheckpointCodec, RoundTrips) {
    const RecoveryCheckpoint c = sample();
    const Result<RecoveryCheckpoint> decoded =
        decode_recovery_checkpoint(encode_recovery_checkpoint(c), 500);
    ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
    EXPECT_EQ(*decoded, c);

    const RecoveryCheckpoint empty{.base_offset = 77, .next_offset = 77};
    const Result<RecoveryCheckpoint> e =
        decode_recovery_checkpoint(encode_recovery_checkpoint(empty), 77);
    ASSERT_TRUE(e.ok()) << e.error().to_string();
    EXPECT_EQ(*e, empty);
}

TEST(RecoveryCheckpointCodec, RejectsEverySingleByteFlipAndTruncation) {
    const Bytes encoded = encode_recovery_checkpoint(sample());
    for (std::size_t i = 0; i < encoded.size(); ++i) {
        Bytes damaged = encoded;
        damaged[i] ^= std::byte{0x04};
        EXPECT_FALSE(decode_recovery_checkpoint(damaged, 500).ok()) << "byte " << i;
    }
    for (std::size_t n = 0; n < encoded.size(); ++n) {
        EXPECT_FALSE(decode_recovery_checkpoint(ByteSpan(encoded).first(n), 500).ok()) << n;
    }
}

TEST(RecoveryCheckpointCodec, RejectsInconsistentContentsEvenWithAValidChecksum) {
    const auto rejected = [](RecoveryCheckpoint c, std::uint64_t base = 500) {
        return !decode_recovery_checkpoint(encode_recovery_checkpoint(c), base).ok();
    };
    EXPECT_TRUE(rejected(sample(), 501)) << "another segment's checkpoint";
    RecoveryCheckpoint c = sample();
    c.index[1].position = 9000;
    EXPECT_TRUE(rejected(c)) << "an entry at the durable size";
    c = sample();
    c.index[2].relative_offset = 60;
    EXPECT_TRUE(rejected(c)) << "an entry at the next offset";
    c = sample();
    std::swap(c.index[1], c.index[2]);
    EXPECT_TRUE(rejected(c)) << "entries out of order";
    c = sample();
    c.index.erase(c.index.begin());
    EXPECT_TRUE(rejected(c)) << "the first batch must be indexed";
    c = sample();
    c.producers[1].record_count = 11;
    EXPECT_TRUE(rejected(c)) << "a producer batch past the next offset";
    c = sample();
    c.producers[0].base_offset = 499;
    EXPECT_TRUE(rejected(c)) << "a producer batch before the segment";
    c = sample();
    std::swap(c.producers[0], c.producers[1]);
    EXPECT_TRUE(rejected(c)) << "producer batches out of order";
    c = sample();
    c.durable_size = 16;
    EXPECT_TRUE(rejected(c)) << "shorter than a segment header";
    c = RecoveryCheckpoint{.base_offset = 500, .durable_size = 32, .next_offset = 501};
    EXPECT_TRUE(rejected(c)) << "offsets without bytes";
}

TEST(RecoveryCheckpointCodec, FileNames) {
    EXPECT_EQ(checkpoint_file_name(52311), "00000000000000052311.ckp");
    EXPECT_EQ(parse_checkpoint_file_name("00000000000000052311.ckp"), 52311U);
    EXPECT_FALSE(parse_checkpoint_file_name("00000000000000052311.log"));
    EXPECT_FALSE(parse_checkpoint_file_name("0000000000000052311.ckp"));
    EXPECT_FALSE(parse_checkpoint_file_name("99999999999999999999.ckp")) << "beyond u64";
}

TEST(OffsetIndexResume, ContinuesExactlyAsAnUninterruptedIndex) {
    // Index 30 batches of 300 bytes in one go...
    OffsetIndex whole(1000, 1024);
    std::uint32_t position = 32;
    for (std::uint64_t i = 0; i < 30; ++i) {
        whole.on_batch(1000 + i * 4, position, 300, static_cast<std::int64_t>(i % 7));
        position += 300;
    }
    // ...and the same with a checkpoint taken after batch 17, resumed from
    // its last entry: re-adding from that entry's batch gives the same index.
    OffsetIndex first(1000, 1024);
    position = 32;
    for (std::uint64_t i = 0; i < 18; ++i) {
        first.on_batch(1000 + i * 4, position, 300, static_cast<std::int64_t>(i % 7));
        position += 300;
    }
    const std::vector<IndexEntry> saved = first.entries();
    ASSERT_GE(saved.size(), 2U);
    OffsetIndex resumed = OffsetIndex::resume(1000, 1024, saved);
    const IndexEntry& last = saved.back();
    position = last.position;
    for (std::uint64_t i = last.relative_offset / 4; i < 30; ++i) {
        resumed.on_batch(1000 + i * 4, position, 300, static_cast<std::int64_t>(i % 7));
        position += 300;
    }
    EXPECT_EQ(resumed.entries(), whole.entries());
    EXPECT_EQ(resumed.max_timestamp_ms(), whole.max_timestamp_ms());
}

}  // namespace
}  // namespace rivet::storage
