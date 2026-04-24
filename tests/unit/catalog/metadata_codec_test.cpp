#include "catalog/metadata_codec.hpp"

#include <gtest/gtest.h>

namespace rivet::catalog {
namespace {

TopicInfo sample_topic(std::uint64_t id, std::string name, std::uint32_t partitions = 3) {
    TopicInfo t;
    t.id = id;
    t.name = std::move(name);
    t.partitions = partitions;
    t.config.durability = storage::Durability::os_buffered;
    t.config.retention_ms = 3'600'000;
    t.config.retention_bytes = 1ULL << 30U;
    t.created_ms = 1'700'000'000'123;
    return t;
}

MetadataEntry round_trip(const MetadataEntry& e) {
    const auto decoded = decode_entry(encode_entry(e));
    EXPECT_TRUE(decoded.ok()) << decoded.error().to_string();
    return decoded.value();
}

TEST(MetadataCodec, EveryEntryTypeRoundTrips) {
    EXPECT_EQ(std::get<ServerStarted>(round_trip(ServerStarted{42})).incarnation, 42U);

    const TopicInfo t = sample_topic(7, "orders");
    EXPECT_EQ(std::get<TopicCreated>(round_trip(TopicCreated{t})).topic, t);

    TopicConfig unlimited;
    unlimited.retention_ms.reset();
    const auto updated = std::get<TopicConfigUpdated>(round_trip(TopicConfigUpdated{7, unlimited}));
    EXPECT_EQ(updated.topic_id, 7U);
    EXPECT_EQ(updated.config, unlimited);
    EXPECT_FALSE(updated.config.retention_ms.has_value());

    EXPECT_EQ(std::get<TopicDeleting>(round_trip(TopicDeleting{9})).topic_id, 9U);
    EXPECT_EQ(std::get<TopicDeleted>(round_trip(TopicDeleted{9})).topic_id, 9U);
    const auto grown = std::get<TopicPartitionsAdded>(
        round_trip(TopicPartitionsAdded{.topic_id = 9, .partitions = 12}));
    EXPECT_EQ(grown.topic_id, 9U);
    EXPECT_EQ(grown.partitions, 12U);

    const OffsetsCommitted commit{.group = "billing",
                                  .commit_time_ms = 55,
                                  .commits = {{7, 0, 100, 5, "worker-a"}, {7, 2, 3, 5, ""}}};
    const auto decoded = std::get<OffsetsCommitted>(round_trip(commit));
    EXPECT_EQ(decoded.group, "billing");
    EXPECT_EQ(decoded.commit_time_ms, 55);
    ASSERT_EQ(decoded.commits.size(), 2U);
    EXPECT_EQ(decoded.commits[0].offset, 100U);
    EXPECT_EQ(decoded.commits[0].metadata, "worker-a");
    EXPECT_EQ(decoded.commits[1].partition, 2U);
}

TEST(MetadataCodec, UnknownEntryTypeIsUnsupportedNotCorrupt) {
    Bytes raw;
    ByteWriter(raw).u16(999);
    EXPECT_EQ(decode_entry(raw).code(), ErrorCode::unsupported_format);
}

TEST(MetadataCodec, MalformedEntriesAreCorrupt) {
    Bytes truncated = encode_entry(TopicCreated{sample_topic(1, "a")});
    truncated.pop_back();
    EXPECT_EQ(decode_entry(truncated).code(), ErrorCode::corrupt_data);

    Bytes trailing = encode_entry(ServerStarted{1});
    trailing.push_back(std::byte{0});
    EXPECT_EQ(decode_entry(trailing).code(), ErrorCode::corrupt_data);

    // A topic name that violates the naming rule cannot have been written by us.
    EXPECT_EQ(decode_entry(encode_entry(TopicCreated{sample_topic(1, "../etc")})).code(),
              ErrorCode::corrupt_data);

    // A huge commit count with no data behind it must not allocate or succeed.
    Bytes hostile;
    ByteWriter w(hostile);
    w.u16(6);
    w.string16("g");
    w.i64(0);
    w.u32(0xFFFFFFFF);
    EXPECT_EQ(decode_entry(hostile).code(), ErrorCode::corrupt_data);
}

TEST(MetadataCodec, ApplyBuildsStateAndRejectsInconsistentEntries) {
    CatalogState s;
    ASSERT_TRUE(apply_entry(s, ServerStarted{1}).ok());
    EXPECT_EQ(apply_entry(s, ServerStarted{1}).code(), ErrorCode::corrupt_data)
        << "incarnations only move forward";

    ASSERT_TRUE(apply_entry(s, TopicCreated{sample_topic(5, "orders")}).ok());
    EXPECT_EQ(s.next_topic_id, 6U);
    EXPECT_EQ(apply_entry(s, TopicCreated{sample_topic(6, "orders")}).code(),
              ErrorCode::corrupt_data)
        << "duplicate name";
    EXPECT_EQ(apply_entry(s, TopicCreated{sample_topic(5, "other")}).code(),
              ErrorCode::corrupt_data)
        << "duplicate id";

    ASSERT_TRUE(
        apply_entry(s, OffsetsCommitted{.group = "g", .commits = {{5, 1, 10, 1, ""}}}).ok());
    EXPECT_EQ(s.positions.size(), 1U);
    const CatalogState before = s;
    EXPECT_EQ(apply_entry(s, OffsetsCommitted{.group = "g",
                                              .commits = {{5, 0, 1, 1, ""}, {5, 3, 1, 1, ""}}})
                  .code(),
              ErrorCode::corrupt_data)
        << "partition 3 does not exist";
    EXPECT_EQ(s, before) << "a rejected entry leaves the state unchanged";

    EXPECT_EQ(apply_entry(s, TopicDeleted{5}).code(), ErrorCode::corrupt_data)
        << "deletion requires the deleting phase";
    ASSERT_TRUE(apply_entry(s, TopicDeleting{5}).ok());
    EXPECT_EQ(apply_entry(s, TopicConfigUpdated{5, TopicConfig{}}).code(), ErrorCode::corrupt_data);
    EXPECT_EQ(apply_entry(s, OffsetsCommitted{.group = "g", .commits = {{5, 0, 1, 1, ""}}}).code(),
              ErrorCode::corrupt_data);
    ASSERT_TRUE(apply_entry(s, TopicDeleted{5}).ok());
    EXPECT_TRUE(s.topics.empty());
    EXPECT_TRUE(s.positions.empty()) << "positions are dropped with their topic";
    EXPECT_EQ(s.next_topic_id, 6U) << "ids are never reused";
}

TEST(MetadataCodec, TopicPartitionsAddedHasAFixedLayout) {
    // Type 7, then u64 topic_id and u32 partitions, little-endian
    // (docs/contracts/metadata.md).
    const Bytes encoded = encode_entry(TopicPartitionsAdded{.topic_id = 5, .partitions = 3});
    const Bytes expected = {std::byte{7}, std::byte{0}, std::byte{5}, std::byte{0}, std::byte{0},
                            std::byte{0}, std::byte{0}, std::byte{0}, std::byte{0}, std::byte{0},
                            std::byte{3}, std::byte{0}, std::byte{0}, std::byte{0}};
    EXPECT_EQ(encoded, expected);
}

TEST(MetadataCodec, PartitionsOnlyGrowOnActiveTopics) {
    CatalogState s;
    ASSERT_TRUE(apply_entry(s, TopicCreated{sample_topic(5, "orders")}).ok());
    const std::uint32_t before = s.topics.at(5).partitions;
    EXPECT_EQ(apply_entry(s, TopicPartitionsAdded{.topic_id = 5, .partitions = before}).code(),
              ErrorCode::corrupt_data)
        << "the same count is not growth";
    EXPECT_EQ(apply_entry(s, TopicPartitionsAdded{.topic_id = 5, .partitions = before - 1}).code(),
              ErrorCode::corrupt_data);
    EXPECT_EQ(apply_entry(
                  s, TopicPartitionsAdded{.topic_id = 5, .partitions = kMaxPartitionsPerTopic + 1})
                  .code(),
              ErrorCode::corrupt_data);
    EXPECT_EQ(apply_entry(s, TopicPartitionsAdded{.topic_id = 6, .partitions = 9}).code(),
              ErrorCode::corrupt_data)
        << "unknown topic";
    ASSERT_TRUE(apply_entry(s, TopicPartitionsAdded{.topic_id = 5, .partitions = before + 2}).ok());
    EXPECT_EQ(s.topics.at(5).partitions, before + 2);
    // A commit for a new partition is now consistent.
    EXPECT_TRUE(
        apply_entry(s, OffsetsCommitted{.group = "g", .commits = {{5, before + 1, 0, 1, ""}}})
            .ok());
    ASSERT_TRUE(apply_entry(s, TopicDeleting{5}).ok());
    EXPECT_EQ(apply_entry(s, TopicPartitionsAdded{.topic_id = 5, .partitions = before + 3}).code(),
              ErrorCode::corrupt_data)
        << "a deleting topic does not grow";
}

// Found by the metadata_entry fuzz target (regression input in
// fuzz/regressions/metadata_entry/): an id of UINT64_MAX made next_topic_id
// wrap to zero, producing a state whose snapshot did not round-trip.
TEST(MetadataCodec, TopicIdsMustBeFreshAndCannotWrapNextId) {
    CatalogState s;
    EXPECT_EQ(apply_entry(s, TopicCreated{sample_topic(UINT64_MAX, "x")}).code(),
              ErrorCode::corrupt_data);
    EXPECT_EQ(s.next_topic_id, 1U);
    ASSERT_TRUE(apply_entry(s, TopicCreated{sample_topic(5, "a")}).ok());
    EXPECT_EQ(apply_entry(s, TopicCreated{sample_topic(3, "b")}).code(), ErrorCode::corrupt_data)
        << "ids below next_topic_id were never handed out";
    EXPECT_TRUE(apply_entry(s, TopicCreated{sample_topic(6, "b")}).ok());
}

TEST(Snapshot, RoundTripsFullState) {
    Snapshot snap;
    snap.applied_offset = 1234;
    snap.state.incarnation = 9;
    ASSERT_TRUE(apply_entry(snap.state, TopicCreated{sample_topic(1, "a", 2)}).ok());
    ASSERT_TRUE(apply_entry(snap.state, TopicCreated{sample_topic(2, "b", 1)}).ok());
    ASSERT_TRUE(apply_entry(snap.state, TopicDeleting{2}).ok());
    ASSERT_TRUE(
        apply_entry(snap.state, OffsetsCommitted{.group = "g1",
                                                 .commit_time_ms = 77,
                                                 .commits = {{1, 0, 5, 3, "m"}, {1, 1, 8, 3, ""}}})
            .ok());
    const auto decoded = decode_snapshot(encode_snapshot(snap));
    ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
    EXPECT_EQ(decoded->applied_offset, 1234U);
    EXPECT_EQ(decoded->state, snap.state);
    EXPECT_EQ(decoded->state.topics.at(2).state, TopicState::deleting);
}

TEST(Snapshot, RejectsDamageAndUnknownVersions) {
    Snapshot snap;
    ASSERT_TRUE(apply_entry(snap.state, TopicCreated{sample_topic(1, "a")}).ok());
    const Bytes good = encode_snapshot(snap);

    Bytes flipped = good;
    flipped.back() ^= std::byte{1};
    EXPECT_EQ(decode_snapshot(flipped).code(), ErrorCode::corrupt_data);

    EXPECT_EQ(decode_snapshot(ByteSpan(good).first(good.size() - 3)).code(),
              ErrorCode::corrupt_data);

    Bytes version = good;
    store_u16le(version.data() + 4, 2);
    EXPECT_EQ(decode_snapshot(version).code(), ErrorCode::unsupported_format);

    Bytes magic = good;
    magic[0] = std::byte{0};
    EXPECT_EQ(decode_snapshot(magic).code(), ErrorCode::corrupt_data);
}

TEST(TopicNames, AcceptsSafeNamesOnly) {
    for (const char* ok : {"orders", "a", "Orders.v2", "x_y-z", "123"}) {
        EXPECT_TRUE(validate_topic_name(ok).ok()) << ok;
    }
    for (const char* bad : {"", ".", "..", "a/b", "../x", "a b", "tab\t", "caf\xc3\xa9", "x\n"}) {
        EXPECT_EQ(validate_topic_name(bad).code(), ErrorCode::invalid_argument) << bad;
    }
    EXPECT_TRUE(validate_topic_name(std::string(200, 'a')).ok());
    EXPECT_FALSE(validate_topic_name(std::string(201, 'a')).ok());
    EXPECT_FALSE(validate_group_name("g/1").ok());
}

TEST(TopicConfig, Validation) {
    EXPECT_TRUE(TopicConfig{}.validate().ok());
    TopicConfig c;
    c.retention_ms = 0;
    EXPECT_FALSE(c.validate().ok());
    c = TopicConfig{};
    c.retention_bytes = 0;
    EXPECT_FALSE(c.validate().ok());
    c = TopicConfig{};
    c.segment_bytes = 1;
    EXPECT_FALSE(c.validate().ok());
    c = TopicConfig{};
    c.max_batch_bytes = 100;
    EXPECT_FALSE(c.validate().ok());
    EXPECT_EQ(parse_durability("os-buffered"), storage::Durability::os_buffered);
    EXPECT_EQ(to_string(storage::Durability::fsync), "fsync");
    EXPECT_FALSE(parse_durability("async").has_value());
}

}  // namespace
}  // namespace rivet::catalog
