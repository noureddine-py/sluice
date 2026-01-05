// SDK internals that need no server: backoff, the key partitioner, record
// encoding and decoding, and the wire sets built from caller input.

#include <chrono>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <rivet/producer.hpp>
#include <rivet/types.hpp>

#include "client/backoff.hpp"
#include "client/wire.hpp"
#include "record/batch_builder.hpp"

namespace rivet::client {
namespace {

using std::chrono::milliseconds;

TEST(BackoffTest, GrowsExponentiallyUpToTheCap) {
    const Backoff backoff(milliseconds(50), milliseconds(1'000));
    EXPECT_EQ(backoff.ceiling(0), milliseconds(0));
    EXPECT_EQ(backoff.ceiling(1), milliseconds(50));
    EXPECT_EQ(backoff.ceiling(2), milliseconds(100));
    EXPECT_EQ(backoff.ceiling(3), milliseconds(200));
    EXPECT_EQ(backoff.ceiling(5), milliseconds(800));
    EXPECT_EQ(backoff.ceiling(6), milliseconds(1'000));
    EXPECT_EQ(backoff.ceiling(4'000'000'000U), milliseconds(1'000));  // no overflow
}

TEST(BackoffTest, JitterStaysInTheUpperHalfOfTheCeiling) {
    const Backoff backoff(milliseconds(50), milliseconds(1'000));
    EXPECT_EQ(backoff.delay(3, 0), milliseconds(100));
    EXPECT_EQ(backoff.delay(3, 100), milliseconds(200));
    EXPECT_EQ(backoff.delay(0, 12345), milliseconds(0));
    std::mt19937_64 rng(7);
    bool varied = false;
    std::chrono::milliseconds first = backoff.next(4, rng);
    for (int i = 0; i < 1'000; ++i) {
        const std::chrono::milliseconds d = backoff.next(4, rng);
        EXPECT_GE(d, milliseconds(200));
        EXPECT_LE(d, milliseconds(400));
        varied = varied || d != first;
    }
    EXPECT_TRUE(varied);
}

TEST(PartitionerTest, MatchesTheDocumentedFnv1aValues) {
    // Golden values: changing the partitioner would move keys between
    // partitions of existing topics.
    EXPECT_EQ(partition_for_key("", 4), 1U);   // 0xcbf29ce484222325 % 4
    EXPECT_EQ(partition_for_key("a", 7), 5U);  // 0xaf63dc4c8601ec8c % 7
    EXPECT_EQ(partition_for_key("foobar", 1024), 1000U);
    EXPECT_EQ(partition_for_key("user-42", 4), 3U);
    EXPECT_EQ(partition_for_key("order-1001", 7), 0U);
    EXPECT_EQ(partition_for_key(std::string("\0\xff", 2), 1), 0U);
}

TEST(WireTest, EncodedRecordSizeMatchesTheBatchBuilder) {
    record::BatchBuilder builder(client_batch_limits(1U << 20U));
    const std::vector<Record> records = {
        Record{.key = std::nullopt, .value = "v", .headers = {}, .timestamp_ms = 1},
        Record{.key = "key",
               .value = std::string(300, 'x'),
               .headers = {{"h", "value"}, {"", ""}},
               .timestamp_ms = 2},
    };
    for (const Record& r : records) {
        const std::size_t before = builder.encoded_size();
        ASSERT_TRUE(add_record(builder, r, 0).ok());
        EXPECT_EQ(builder.encoded_size() - before, encoded_record_size(r));
    }
}

TEST(WireTest, DecodesBatchesFromTheRequestedOffset) {
    const std::vector<Record> records = {
        Record{.key = "a", .value = "one", .headers = {{"n", "1"}}, .timestamp_ms = 10},
        Record{.key = std::nullopt, .value = "two", .headers = {}, .timestamp_ms = std::nullopt},
        Record{.key = "c", .value = "three", .headers = {}, .timestamp_ms = 30},
    };
    Result<Bytes> first = encode_batch(records, 20);
    ASSERT_TRUE(first.ok()) << first.error().to_string();
    record::assign_base_offset(*first, 100);
    Result<Bytes> second = encode_batch(std::vector<Record>{records[0]}, 40);
    ASSERT_TRUE(second.ok());
    record::assign_base_offset(*second, 103);
    Bytes both = *first;
    both.insert(both.end(), second->begin(), second->end());

    const Result<std::vector<Message>> all = decode_messages("t", 2, 100, both);
    ASSERT_TRUE(all.ok()) << all.error().to_string();
    ASSERT_EQ(all->size(), 4U);
    EXPECT_EQ((*all)[0].topic, "t");
    EXPECT_EQ((*all)[0].partition, 2U);
    EXPECT_EQ((*all)[0].offset, 100U);
    EXPECT_EQ((*all)[0].key, std::optional<std::string>("a"));
    EXPECT_EQ((*all)[0].headers, records[0].headers);
    EXPECT_EQ((*all)[1].timestamp_ms, 20);  // defaulted to the encoding time
    EXPECT_EQ((*all)[3].offset, 103U);

    const Result<std::vector<Message>> tail = decode_messages("t", 2, 102, both);
    ASSERT_TRUE(tail.ok());
    ASSERT_EQ(tail->size(), 2U);
    EXPECT_EQ(tail->front().value, "three");
}

TEST(WireTest, DecodesCompressedBatches) {
    record::BatchBuilder builder(client_batch_limits(1U << 20U), record::Compression::zstd);
    const Record r{.key = "k", .value = std::string(4'000, 'z'), .headers = {}, .timestamp_ms = 5};
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(add_record(builder, r, 0).ok());
    }
    const std::size_t uncompressed = builder.encoded_size();
    const Bytes batch = builder.finish(7);
    EXPECT_LT(batch.size(), uncompressed);  // it did compress
    const Result<std::vector<Message>> messages = decode_messages("z", 0, 8, batch);
    ASSERT_TRUE(messages.ok()) << messages.error().to_string();
    ASSERT_EQ(messages->size(), 3U);
    EXPECT_EQ(messages->front().offset, 8U);
    EXPECT_EQ(messages->front().value, r.value);
}

TEST(WireTest, RejectsDamagedOrTruncatedBatches) {
    Result<Bytes> batch = encode_batch(std::vector<Record>{Record{.value = "payload"}}, 0);
    ASSERT_TRUE(batch.ok());
    Bytes corrupt = *batch;
    corrupt.back() ^= std::byte{0x01};
    EXPECT_EQ(decode_messages("t", 0, 0, corrupt).code(), ErrorCode::protocol_error);
    const Bytes truncated(batch->begin(), batch->end() - 1);
    EXPECT_EQ(decode_messages("t", 0, 0, truncated).code(), ErrorCode::protocol_error);
    EXPECT_EQ(decode_messages("t", 0, 0, ByteSpan(batch->data(), 10)).code(),
              ErrorCode::protocol_error);
    // The same batch twice goes backwards in offsets.
    Bytes repeated = *batch;
    repeated.insert(repeated.end(), batch->begin(), batch->end());
    EXPECT_EQ(decode_messages("t", 0, 0, repeated).code(), ErrorCode::protocol_error);
    EXPECT_TRUE(decode_messages("t", 0, 0, {}).ok());
}

TEST(WireTest, RefusesEmptyAndOversizedBatches) {
    EXPECT_EQ(encode_batch({}, 0).code(), ErrorCode::invalid_argument);
    const std::vector<Record> huge = {
        Record{.value = std::string(record::BatchLimits::kMaxValueBytesCap + 1, 'h')}};
    EXPECT_EQ(encode_batch(huge, 0).code(), ErrorCode::record_too_large);
}

TEST(WireTest, BuildsCanonicalSets) {
    const std::vector<std::string> topics = {"b", "a", "b"};
    EXPECT_EQ(subscription_set(topics), (std::vector<std::string>{"a", "b"}));

    const std::vector<TopicPartition> partitions = {{.topic = "b", .partition = 0},
                                                    {.topic = "a", .partition = 2},
                                                    {.topic = "a", .partition = 1},
                                                    {.topic = "a", .partition = 2}};
    const std::vector<protocol::TopicPartition> set = partition_set(partitions);
    ASSERT_EQ(set.size(), 3U);
    EXPECT_EQ(set[0], (protocol::TopicPartition{.topic = "a", .partition = 1}));
    EXPECT_EQ(set[2], (protocol::TopicPartition{.topic = "b", .partition = 0}));

    const std::vector<OffsetCommit> commits = {
        {.topic = "z", .partition = 0, .offset = 5, .metadata = ""},
        {.topic = "a", .partition = 3, .offset = 1, .metadata = "m"}};
    const Result<std::vector<protocol::CommitEntry>> sorted = commit_set(commits);
    ASSERT_TRUE(sorted.ok());
    EXPECT_EQ(sorted->front().topic, "a");
    const std::vector<OffsetCommit> twice = {commits[0], commits[0]};
    EXPECT_EQ(commit_set(twice).code(), ErrorCode::invalid_argument);
}

TEST(TypesTest, NamesEnumerations) {
    EXPECT_EQ(to_string(Durability::os_buffered), "os-buffered");
    EXPECT_EQ(to_string(AckLevel::durable), "durable");
    EXPECT_EQ(to_string(PartitionState::failed), "failed");
    EXPECT_EQ(to_string(Compression::zstd), "zstd");
}

}  // namespace
}  // namespace rivet::client
