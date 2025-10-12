#include "protocol/partition_messages.hpp"

#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"
#include "message_samples.hpp"

namespace rivet::protocol {
namespace {

using test::hex;
using test::sample;
using test::Sample;

constexpr std::uint64_t kU64Max = std::numeric_limits<std::uint64_t>::max();

// Backing storage for the batch views of the hard-limit samples.
ByteSpan big_buffer(std::size_t size) {
    static const Bytes buffer(std::size_t{kMaxPayloadSize} + 1, std::byte{0x42});
    return ByteSpan(buffer).first(size);
}

std::vector<Sample> valid_samples() {
    return {
        sample("publish",
               PublishRequest{.topic = "orders", .partition = 2, .batch = as_bytes("batch-bytes")}),
        sample(
            "publish acknowledged durable",
            PublishResponse{.base_offset = 100, .record_count = 3, .ack_level = AckLevel::durable}),
        sample(
            "publish acknowledged written",
            PublishResponse{.base_offset = 0, .record_count = 1, .ack_level = AckLevel::written}),
        sample("publish ending at the last offset",
               PublishResponse{
                   .base_offset = kU64Max - 3, .record_count = 3, .ack_level = AckLevel::durable}),
        sample("fetch", FetchRequest{.topic = "orders",
                                     .partition = 0,
                                     .offset = 42,
                                     .max_bytes = 1U << 20U,
                                     .max_wait_ms = 500}),
        sample("fetch with a zero budget and no wait",
               FetchRequest{.topic = "orders", .partition = 7, .offset = kU64Max}),
        sample("fetch response",
               FetchResponse{
                   .log_start_offset = 10, .high_watermark = 50, .batches = as_bytes("batches")}),
        sample("empty fetch response", FetchResponse{.log_start_offset = 5, .high_watermark = 5}),
        sample(
            "earliest offset",
            ListOffsetsRequest{.topic = "orders", .partition = 1, .query = OffsetQuery::earliest}),
        sample("latest offset",
               ListOffsetsRequest{.topic = "orders", .partition = 1, .query = OffsetQuery::latest}),
        sample("offset by timestamp", ListOffsetsRequest{.topic = "orders",
                                                         .partition = 1,
                                                         .query = OffsetQuery::timestamp,
                                                         .timestamp_ms = 1'700'000'000'000}),
        sample("offset by negative timestamp", ListOffsetsRequest{.topic = "orders",
                                                                  .partition = 1,
                                                                  .query = OffsetQuery::timestamp,
                                                                  .timestamp_ms = -1}),
        sample("offsets found",
               ListOffsetsResponse{.offset = 17, .log_start_offset = 3, .high_watermark = 90}),
        sample("no offset at or after the timestamp",
               ListOffsetsResponse{.offset = {}, .log_start_offset = 3, .high_watermark = 90}),
    };
}

test::LimitTable limits() {
    test::LimitTable table;
    const auto name = [](std::size_t n) { return std::string(n, 'n'); };
    table.add("Publish topic", kMaxNameSize, [&](std::size_t n) {
        return PublishRequest{.topic = name(n), .partition = 0, .batch = as_bytes("b")};
    });
    table.add("Fetch topic", kMaxNameSize,
              [&](std::size_t n) { return FetchRequest{.topic = name(n)}; });
    table.add("ListOffsets topic", kMaxNameSize, [&](std::size_t n) {
        return ListOffsetsRequest{.topic = name(n), .query = OffsetQuery::latest};
    });
    table.add("max_wait_ms", kMaxFetchWaitMs, [](std::size_t n) {
        return FetchRequest{.topic = "t", .max_wait_ms = static_cast<std::uint32_t>(n)};
    });
    table.add("record batch", kMaxPayloadSize, [](std::size_t n) {
        return PublishRequest{.topic = "t", .partition = 0, .batch = big_buffer(n)};
    });
    table.add("fetched batches", kMaxPayloadSize,
              [](std::size_t n) { return FetchResponse{.batches = big_buffer(n)}; });
    return table;
}

std::vector<Sample> invalid_samples() {
    return {
        sample("publish without a batch", PublishRequest{.topic = "orders", .partition = 0}),
        sample("ack level 0",
               PublishResponse{
                   .base_offset = 0, .record_count = 1, .ack_level = static_cast<AckLevel>(0)}),
        sample("ack level past the last value",
               PublishResponse{
                   .base_offset = 0, .record_count = 1, .ack_level = static_cast<AckLevel>(3)}),
        sample(
            "acknowledged batch without records",
            PublishResponse{.base_offset = 0, .record_count = 0, .ack_level = AckLevel::durable}),
        sample("acknowledged offsets overflow",
               PublishResponse{
                   .base_offset = kU64Max, .record_count = 1, .ack_level = AckLevel::durable}),
        sample("fetch log start above high watermark",
               FetchResponse{.log_start_offset = 6, .high_watermark = 5}),
        sample("list-offsets log start above high watermark",
               ListOffsetsResponse{.offset = 6, .log_start_offset = 6, .high_watermark = 5}),
        sample(
            "query 0",
            ListOffsetsRequest{.topic = "t", .partition = 0, .query = static_cast<OffsetQuery>(0)}),
        sample(
            "query past the last value",
            ListOffsetsRequest{.topic = "t", .partition = 0, .query = static_cast<OffsetQuery>(4)}),
    };
}

TEST(PartitionMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
    test::expect_round_trips(limits().at_limit);
}

TEST(PartitionMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
    test::expect_exact_length(limits().at_limit);
}

TEST(PartitionMessages, EveryLimitAdmitsExactlyItsValue) {
    test::expect_rejected(limits().over_limit);
}

TEST(PartitionMessages, InvalidValuesAreRejectedOnBothSides) {
    test::expect_rejected(invalid_samples());
}

TEST(PartitionMessages, TimestampIsCarriedOnlyByATimestampQuery) {
    // Set on another query it is invalid for the sender; it is not encoded,
    // so it cannot reach a receiver.
    const ListOffsetsRequest stray{
        .topic = "t", .partition = 0, .query = OffsetQuery::earliest, .timestamp_ms = 5};
    EXPECT_EQ(stray.validate().code(), ErrorCode::invalid_argument);

    Bytes body;
    ByteWriter w(body);
    stray.encode(w);
    EXPECT_EQ(body, hex({0x01, 0x00, 't', 0x00, 0x00, 0x00, 0x00, 0x01}));
}

TEST(PartitionMessages, DecodedRecordDataAliasesTheBody) {
    Bytes body;
    ByteWriter w(body);
    PublishRequest{.topic = "t", .partition = 0, .batch = as_bytes("xyz")}.encode(w);
    const Result<PublishRequest> decoded = PublishRequest::decode(body);
    ASSERT_TRUE(decoded.ok());
    EXPECT_EQ(decoded->batch.data(), body.data() + body.size() - 3);
}

TEST(PartitionMessages, Layouts) {
    const auto encoded = [](const auto& message) {
        Bytes out;
        ByteWriter w(out);
        message.encode(w);
        return out;
    };
    EXPECT_EQ(encoded(PublishRequest{.topic = "t", .partition = 1, .batch = hex({0xAB, 0xCD})}),
              hex({0x01, 0x00, 't',                        // topic
                   0x01, 0x00, 0x00, 0x00,                 // partition
                   0x02, 0x00, 0x00, 0x00, 0xAB, 0xCD}));  // batch
    EXPECT_EQ(encoded(PublishResponse{
                  .base_offset = 5, .record_count = 2, .ack_level = AckLevel::written}),
              hex({0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01}));
    EXPECT_EQ(
        encoded(ListOffsetsRequest{
            .topic = "t", .partition = 0, .query = OffsetQuery::timestamp, .timestamp_ms = 1}),
        hex({0x01, 0x00, 't', 0x00, 0x00, 0x00, 0x00, 0x03,  // topic, partition, query
             0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}));
    EXPECT_EQ(
        encoded(ListOffsetsResponse{.offset = {}, .log_start_offset = 1, .high_watermark = 2}),
        hex({0x00,                                            // offset absent
             0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  // log_start_offset
             0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}));
}

}  // namespace
}  // namespace rivet::protocol
