// AlterTopicConfig and DescribeGroup (wire-protocol.md sections 12.2 and
// 12.4): round trips, exact decoding, every limit, invalid values and
// hostile list counts, and the DescribeGroup byte layout.

#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"
#include "message_samples.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/topic_messages.hpp"

namespace rivet::protocol {
namespace {

using test::hex;
using test::sample;
using test::Sample;

const std::string kMember(32, 'f');

GroupMember member(std::string id, std::vector<std::string> topics,
                   std::vector<TopicAssignment> assignment) {
    return GroupMember{.member_id = std::move(id),
                       .lease_remaining_ms = 9'500,
                       .topics = std::move(topics),
                       .assignment = std::move(assignment)};
}

GroupPosition committed_at(std::string topic, std::uint32_t partition, std::uint64_t offset,
                           std::uint64_t hwm) {
    return GroupPosition{.topic = std::move(topic),
                         .partition = partition,
                         .committed = offset,
                         .metadata = {},
                         .high_watermark = hwm,
                         .lag = hwm - offset};
}

std::vector<GroupPosition> positions(std::size_t n) {
    std::vector<GroupPosition> out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        out.push_back(committed_at("t", static_cast<std::uint32_t>(i), 1, 3));
    }
    return out;
}

std::vector<GroupMember> members(std::size_t n) {
    std::vector<GroupMember> out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        std::string id = std::to_string(i);
        id.insert(0, 8 - id.size(), '0');  // sorts in numeric order
        out.push_back(member(std::move(id), {}, {}));
    }
    return out;
}

std::vector<Sample> valid_samples() {
    return {
        sample("alter retention",
               AlterTopicConfigRequest{
                   .name = "orders",
                   .config = {.retention_ms = 3'600'000, .retention_bytes = kUnlimited}}),
        sample("alter every field",
               AlterTopicConfigRequest{.name = "orders",
                                       .config = {.durability = Durability::fsync,
                                                  .retention_ms = 1,
                                                  .retention_bytes = 1,
                                                  .segment_bytes = 1U << 20U,
                                                  .segment_ms = 60'000,
                                                  .max_batch_bytes = 1024}}),
        sample("grow to eight partitions",
               CreatePartitionsRequest{.name = "orders", .partitions = 8}),
        sample("describe group", DescribeGroupRequest{.group = "billing"}),
        sample(
            "a group without members",
            DescribeGroupResponse{
                .generation = 0, .members = {}, .positions = {committed_at("orders", 0, 4, 10)}}),
        sample(
            "a live group",
            DescribeGroupResponse{
                .generation = (3ULL << 32U) | 2U,
                .members = {member("a", {"orders"}, {{.topic = "orders", .partitions = {0}}}),
                            member("b", {"orders", "refunds"},
                                   {{.topic = "orders", .partitions = {1}},
                                    {.topic = "refunds", .partitions = {}}})},
                .positions = {committed_at("orders", 0, 7, 7), GroupPosition{.topic = "orders",
                                                                             .partition = 1,
                                                                             .committed = {},
                                                                             .metadata = {},
                                                                             .high_watermark = 12,
                                                                             .lag = {}}}}),
    };
}

test::LimitTable limits() {
    test::LimitTable table;
    const auto text = [](std::size_t n) { return std::string(n, 'x'); };
    table.add("AlterTopicConfig name", kMaxNameSize, [&](std::size_t n) {
        return AlterTopicConfigRequest{.name = text(n), .config = {}};
    });
    table.add("CreatePartitions name", kMaxNameSize, [&](std::size_t n) {
        return CreatePartitionsRequest{.name = text(n), .partitions = 2};
    });
    table.add("DescribeGroup group", kMaxNameSize,
              [&](std::size_t n) { return DescribeGroupRequest{.group = text(n)}; });
    table.add("described members", kMaxDescribedMembers,
              [](std::size_t n) { return DescribeGroupResponse{.members = members(n)}; });
    table.add("described member id", kMaxMemberIdSize, [&](std::size_t n) {
        return DescribeGroupResponse{.members = {member(text(n), {}, {})}};
    });
    table.add("described positions", kMaxCommitEntries,
              [](std::size_t n) { return DescribeGroupResponse{.positions = positions(n)}; });
    table.add("position metadata", kMaxCommitMetadataSize, [&](std::size_t n) {
        GroupPosition p = committed_at("t", 0, 1, 1);
        p.metadata = text(n);
        return DescribeGroupResponse{.positions = {p}};
    });
    return table;
}

std::vector<Sample> invalid_samples() {
    return {
        sample("alter with negative retention",
               AlterTopicConfigRequest{.name = "t", .config = {.retention_ms = -5}}),
        sample("members out of order",
               DescribeGroupResponse{.members = {member("b", {}, {}), member("a", {}, {})}}),
        sample("a member without an id", DescribeGroupResponse{.members = {member("", {}, {})}}),
        sample("a subscription out of order",
               DescribeGroupResponse{.members = {member(kMember, {"b", "a"}, {})}}),
        sample("an assignment out of order",
               DescribeGroupResponse{.members = {member(kMember, {},
                                                        {{.topic = "b", .partitions = {}},
                                                         {.topic = "a", .partitions = {}}})}}),
        sample("positions out of order",
               DescribeGroupResponse{
                   .positions = {committed_at("t", 1, 0, 0), committed_at("t", 0, 0, 0)}}),
        sample("a lag without a committed position",
               DescribeGroupResponse{.positions = {GroupPosition{.topic = "t",
                                                                 .partition = 0,
                                                                 .committed = {},
                                                                 .metadata = {},
                                                                 .high_watermark = 3,
                                                                 .lag = 3}}}),
        sample("a committed position without a lag",
               DescribeGroupResponse{.positions = {GroupPosition{.topic = "t",
                                                                 .partition = 0,
                                                                 .committed = 1,
                                                                 .metadata = {},
                                                                 .high_watermark = 3,
                                                                 .lag = {}}}}),
    };
}

TEST(AdminMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
    test::expect_round_trips(limits().at_limit);
}

TEST(AdminMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
}

TEST(AdminMessages, EveryLimitAdmitsExactlyItsValue) {
    test::expect_rejected(limits().over_limit);
}

TEST(AdminMessages, InvalidValuesAreRejectedOnBothSides) {
    test::expect_rejected(invalid_samples());
}

TEST(AdminMessages, HostileListCountsAreRejectedWithoutAllocating) {
    // The positions list ends the body; the codec reads every list the same way.
    test::expect_hostile_counts_rejected({sample("positions", DescribeGroupResponse{})});
}

TEST(AdminMessages, CreatePartitionsLayout) {
    Bytes body;
    ByteWriter w(body);
    CreatePartitionsRequest{.name = "t", .partitions = 9}.encode(w);
    EXPECT_EQ(body, hex({0x01, 0x00, 't',            // name
                         0x09, 0x00, 0x00, 0x00}));  // partitions
}

TEST(AdminMessages, DescribeGroupLayout) {
    Bytes body;
    ByteWriter w(body);
    DescribeGroupResponse{
        .generation = 2,
        .members = {GroupMember{.member_id = "m",
                                .lease_remaining_ms = 5,
                                .topics = {"t"},
                                .assignment = {{.topic = "t", .partitions = {1}}}}},
        .positions = {GroupPosition{.topic = "t",
                                    .partition = 1,
                                    .committed = 4,
                                    .metadata = "x",
                                    .high_watermark = 6,
                                    .lag = 2}}}
        .encode(w);
    EXPECT_EQ(body, hex({0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  // generation
                         0x01, 0x00, 0x00, 0x00,                          // one member
                         0x01, 0x00, 'm',                                 //   member_id
                         0x05, 0x00, 0x00, 0x00,                          //   lease_remaining_ms
                         0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 't',         //   topics {"t"}
                         0x01, 0x00, 0x00, 0x00,                          //   one assignment
                         0x01, 0x00, 't',                                 //     topic
                         0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00,  //     partitions {1}
                         0x01, 0x00, 0x00, 0x00,                          // one position
                         0x01, 0x00, 't',                                 //   topic
                         0x01, 0x00, 0x00, 0x00,                          //   partition
                         0x01, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  // committed 4
                         0x01, 0x00, 'x',                                       //   metadata
                         0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,        //   high watermark
                         0x01, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}));  // lag 2
}

}  // namespace
}  // namespace rivet::protocol
