// The field readers behind rivet-admin inspect, against the real encoders:
// every field of a well-formed file comes back as written, and every
// truncation stops at the field it cuts, naming it, without reading past
// the input.

#include "operations/inspect_fields.hpp"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "base/crc32c.hpp"
#include "catalog/metadata_codec.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment_format.hpp"

namespace rivet::operations {
namespace {

using ::testing::HasSubstr;

Bytes index_file() {
    storage::OffsetIndex index(500, 1);
    index.on_batch(500, 32, 100, 7);
    index.on_batch(510, 132, 100, 9);
    index.on_batch(520, 232, 100, 8);
    return index.encode(332);
}

storage::RecoveryCheckpoint checkpoint() {
    return storage::RecoveryCheckpoint{
        .base_offset = 500,
        .durable_size = 332,
        .next_offset = 530,
        .index = {{.relative_offset = 0, .position = 32, .max_timestamp_ms = 7},
                  {.relative_offset = 10, .position = 132, .max_timestamp_ms = 9}},
        .producers = {{.producer = {.producer_id = 42, .producer_epoch = 3, .base_sequence = 17},
                       .base_offset = 510,
                       .record_count = 10}},
    };
}

storage::RepairIntent intent() {
    return storage::RepairIntent{
        .quarantine = "/var/quarantine/7/0",
        .steps = {{.action = storage::RepairAction::quarantine,
                   .source = 500,
                   .target = 500,
                   .bytes = {.begin = 132, .end = 232},
                   .crc = 0xABCD},
                  {.action = storage::RepairAction::truncate,
                   .source = 500,
                   .target = 500,
                   .bytes = {.begin = 0, .end = 132}}},
    };
}

TEST(InspectFieldsTest, ASegmentHeaderReadsBackAsWritten) {
    const Bytes header = storage::encode_segment_header({.base_offset = 500,
                                                         .created_ms = 1'700'000'000'000,
                                                         .flags = storage::kSegmentFlagFollowsGap});
    const SegmentHeaderFields f = read_segment_header_fields(header);
    EXPECT_TRUE(f.complete);
    EXPECT_FALSE(f.stop);
    EXPECT_EQ(magic_text(f.magic), "RVSG");
    EXPECT_EQ(f.version, storage::kSegmentFormatVersion);
    EXPECT_EQ(f.flags, storage::kSegmentFlagFollowsGap);
    EXPECT_EQ(f.base_offset, 500U);
    EXPECT_EQ(f.created_ms, 1'700'000'000'000);
    EXPECT_EQ(f.stored_crc, f.computed_crc);
}

TEST(InspectFieldsTest, EveryTruncatedSegmentHeaderNamesTheMissingField) {
    const Bytes header = storage::encode_segment_header({.base_offset = 1});
    for (std::size_t n = 0; n < header.size(); ++n) {
        SCOPED_TRACE(n);
        const SegmentHeaderFields f = read_segment_header_fields(ByteSpan(header).first(n));
        EXPECT_FALSE(f.complete);
        ASSERT_TRUE(f.stop);
        EXPECT_LE(f.stop->position, n);
        EXPECT_THAT(f.stop->reason, HasSubstr(std::format("the file ends at byte {}", n)));
    }
    EXPECT_THAT(read_segment_header_fields(ByteSpan(header).first(9)).stop->reason,
                HasSubstr("base_offset needs 8 bytes at byte 8"));
}

TEST(InspectFieldsTest, AnIndexReadsBackWithItsChecksumsAndEntries) {
    const Bytes data = index_file();
    const IndexFields f = read_index_fields(data, 100);
    ASSERT_TRUE(f.header_complete);
    EXPECT_FALSE(f.stop);
    EXPECT_EQ(magic_text(f.magic), "RVIX");
    EXPECT_EQ(f.base_offset, 500U);
    EXPECT_EQ(f.entry_count, 3U);
    EXPECT_EQ(f.segment_size, 332U);
    EXPECT_EQ(f.stored_header_crc, f.computed_header_crc);
    EXPECT_EQ(f.stored_entries_crc, f.computed_entries_crc);
    EXPECT_EQ(f.entries_present, 3U);
    ASSERT_EQ(f.entries.size(), 3U);
    EXPECT_EQ(f.entries[1],
              (IndexEntryFields{.relative_offset = 10, .position = 132, .max_timestamp_ms = 9}));
    EXPECT_EQ(f.entries[2].max_timestamp_ms, 9) << "the running maximum";
    EXPECT_FALSE(f.first_non_monotonic);
    EXPECT_EQ(f.trailing_bytes, 0U);

    const IndexFields limited = read_index_fields(data, 1);
    EXPECT_EQ(limited.entries.size(), 1U) << "the listing is bounded";
    EXPECT_EQ(limited.entries_present, 3U) << "counting is not";
}

TEST(InspectFieldsTest, AnIndexCutInsideItsEntriesSaysWhichEntry) {
    const Bytes data = index_file();
    const IndexFields f = read_index_fields(ByteSpan(data).first(32 + 16 + 5), 100);
    ASSERT_TRUE(f.header_complete);
    EXPECT_EQ(f.entries_present, 1U);
    ASSERT_TRUE(f.stop);
    EXPECT_EQ(f.stop->position, 48U);
    EXPECT_THAT(f.stop->reason, HasSubstr("entry 1 of 3 needs 16 bytes at byte 48"));
    EXPECT_NE(f.computed_entries_crc, f.stored_entries_crc);
}

TEST(InspectFieldsTest, AnIndexWithEntriesOutOfOrderNamesTheFirst) {
    Bytes data = index_file();
    // Entry 2's position (at 32 + 2*16 + 4) moved before entry 1's.
    data[32 + 2 * 16 + 4] = std::byte{100};
    data[32 + 2 * 16 + 5] = std::byte{0};
    const IndexFields f = read_index_fields(data, 100);
    EXPECT_EQ(f.first_non_monotonic, std::optional<std::uint64_t>(2));
    EXPECT_NE(f.computed_entries_crc, f.stored_entries_crc);
}

TEST(InspectFieldsTest, TrailingBytesAfterAnIndexAreCounted) {
    Bytes data = index_file();
    data.resize(data.size() + 3);
    EXPECT_EQ(read_index_fields(data, 100).trailing_bytes, 3U);
}

TEST(InspectFieldsTest, ACheckpointReadsBackAsWritten) {
    const Bytes data = storage::encode_recovery_checkpoint(checkpoint());
    const CheckpointFields f = read_checkpoint_fields(data, 100);
    ASSERT_TRUE(f.header_complete);
    EXPECT_FALSE(f.stop);
    EXPECT_EQ(magic_text(f.magic), "RVCK");
    EXPECT_EQ(f.durable_size, 332U);
    EXPECT_EQ(f.next_offset, 530U);
    ASSERT_EQ(f.entries.size(), 2U);
    EXPECT_EQ(f.entries[1].position, 132U);
    ASSERT_EQ(f.producers.size(), 1U);
    EXPECT_EQ(f.producers[0], (ProducerBatchFields{.producer_id = 42,
                                                   .epoch = 3,
                                                   .base_sequence = 17,
                                                   .base_offset = 510,
                                                   .record_count = 10}));
    EXPECT_TRUE(f.crc_present);
    EXPECT_EQ(f.stored_crc, f.computed_crc);
}

TEST(InspectFieldsTest, ARepairIntentReadsBackAsWritten) {
    const Bytes data = storage::encode_repair_intent(intent());
    const RepairIntentFields f = read_repair_intent_fields(data, 100);
    ASSERT_TRUE(f.header_complete);
    EXPECT_FALSE(f.stop);
    EXPECT_EQ(magic_text(f.magic), "RVRP");
    EXPECT_EQ(f.quarantine, std::optional<std::string>("/var/quarantine/7/0"));
    ASSERT_EQ(f.steps.size(), 2U);
    EXPECT_EQ(f.steps[0].action, static_cast<std::uint8_t>(storage::RepairAction::quarantine));
    EXPECT_EQ(f.steps[0].begin, 132U);
    EXPECT_EQ(f.steps[0].end, 232U);
    EXPECT_EQ(f.steps[0].crc, 0xABCDU);
    EXPECT_EQ(f.steps[1].action, static_cast<std::uint8_t>(storage::RepairAction::truncate));
    EXPECT_EQ(f.stored_crc, f.computed_crc);
}

TEST(InspectFieldsTest, AQuarantinePathLongerThanTheFileStopsThere) {
    Bytes data = storage::encode_repair_intent(intent());
    data[8] = std::byte{0xFF};  // path length low byte
    data[9] = std::byte{0xFF};
    const RepairIntentFields f = read_repair_intent_fields(data, 100);
    ASSERT_TRUE(f.stop);
    EXPECT_EQ(f.stop->position, 12U);
    EXPECT_THAT(f.stop->reason, HasSubstr("the quarantine path declares 65535 bytes"));
    EXPECT_FALSE(f.quarantine);
}

TEST(InspectFieldsTest, ASnapshotHeaderReadsBackAndATruncatedPayloadIsMeasured) {
    catalog::Snapshot snapshot;
    snapshot.applied_offset = 77;
    snapshot.state.next_topic_id = 5;
    const Bytes data = catalog::encode_snapshot(snapshot);
    const SnapshotHeaderFields f = read_snapshot_header_fields(data);
    ASSERT_TRUE(f.complete);
    EXPECT_FALSE(f.stop);
    EXPECT_EQ(magic_text(f.magic), "RVSN");
    EXPECT_EQ(f.applied_offset, 77U);
    EXPECT_EQ(f.payload_present, f.payload_length);
    EXPECT_EQ(f.stored_payload_crc, f.computed_payload_crc);

    const SnapshotHeaderFields cut =
        read_snapshot_header_fields(ByteSpan(data).first(data.size() - 2));
    ASSERT_TRUE(cut.stop);
    EXPECT_EQ(cut.payload_present, cut.payload_length - 2);
    EXPECT_THAT(cut.stop->reason,
                HasSubstr(std::format("the payload declares {} bytes", cut.payload_length)));
}

// Every prefix of every kind decodes without reading past it and, short of
// the whole file, says where it stopped.
TEST(InspectFieldsTest, EveryPrefixOfEveryKindStopsInsideIt) {
    catalog::Snapshot snapshot;
    snapshot.state.next_topic_id = 2;
    const std::vector<Bytes> files{index_file(), storage::encode_recovery_checkpoint(checkpoint()),
                                   storage::encode_repair_intent(intent()),
                                   catalog::encode_snapshot(snapshot)};
    for (std::size_t k = 0; k < files.size(); ++k) {
        const Bytes& file = files[k];
        for (std::size_t n = 0; n < file.size(); ++n) {
            SCOPED_TRACE(std::format("file {} cut to {} of {} bytes", k, n, file.size()));
            const ByteSpan prefix = ByteSpan(file).first(n);
            std::optional<DecodeStop> stop;
            switch (k) {
                case 0:
                    stop = read_index_fields(prefix, 100).stop;
                    break;
                case 1:
                    stop = read_checkpoint_fields(prefix, 100).stop;
                    break;
                case 2:
                    stop = read_repair_intent_fields(prefix, 100).stop;
                    break;
                default:
                    stop = read_snapshot_header_fields(prefix).stop;
                    break;
            }
            ASSERT_TRUE(stop);
            EXPECT_LE(stop->position, n);
            EXPECT_FALSE(stop->reason.empty());
        }
    }
}

TEST(InspectFieldsTest, BytesAreEscapedAndCut) {
    const std::string raw = std::string("a\\b\n\t\r") + '\0' + "\xff" + "z";
    EXPECT_EQ(escape_bytes(as_bytes(raw), raw.size()), "a\\\\b\\n\\t\\r\\x00\\xffz");
    EXPECT_EQ(escape_bytes(as_bytes(raw), 2), "a\\\\...");
    EXPECT_EQ(magic_text(0x01425652), "RVB.");
}

}  // namespace
}  // namespace rivet::operations
