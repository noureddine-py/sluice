#include "protocol/group_messages.hpp"

#include <cstdint>
#include <format>
#include <string>
#include <utility>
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

const std::string kMember = "8f1c2a7e44b05d9a3e6f71c0b2d48e95";
constexpr std::uint64_t kGeneration = (3ULL << 32U) | 12U;

std::string topic_name(std::size_t i) {
    return std::format("t{:05}", i);
}

std::vector<std::string> topic_names(std::size_t n) {
    std::vector<std::string> names;
    for (std::size_t i = 0; i < n; ++i) {
        names.push_back(topic_name(i));
    }
    return names;
}

std::vector<std::uint32_t> partition_indexes(std::size_t n) {
    std::vector<std::uint32_t> indexes;
    for (std::uint32_t i = 0; i < n; ++i) {
        indexes.push_back(i);
    }
    return indexes;
}

std::vector<CommitEntry> commit_entries(std::size_t n) {
    std::vector<CommitEntry> entries;
    for (std::uint32_t i = 0; i < n; ++i) {
        entries.push_back({.topic = topic_name(i / 4), .partition = i % 4, .offset = i});
    }
    return entries;
}

std::vector<TopicPartition> topic_partitions(std::size_t n) {
    std::vector<TopicPartition> partitions;
    for (std::uint32_t i = 0; i < n; ++i) {
        partitions.push_back({.topic = topic_name(i / 4), .partition = i % 4});
    }
    return partitions;
}

std::vector<CommittedOffset> committed_offsets(std::size_t n) {
    std::vector<CommittedOffset> entries;
    for (std::uint32_t i = 0; i < n; ++i) {
        entries.push_back({.topic = topic_name(i / 4), .partition = i % 4, .offset = i});
    }
    return entries;
}

JoinGroupRequest join(std::vector<std::string> topics) {
    return {.group = "billing",
            .member_id = kMember,
            .session_timeout_ms = 30'000,
            .topics = std::move(topics)};
}

JoinGroupResponse joined(std::vector<TopicAssignment> assignment) {
    return {.member_id = kMember,
            .generation = kGeneration,
            .session_timeout_ms = 30'000,
            .assignment = std::move(assignment)};
}

CommitOffsetsRequest commit(std::vector<CommitEntry> entries) {
    return {.group = "billing",
            .member_id = kMember,
            .generation = kGeneration,
            .entries = std::move(entries)};
}

std::vector<Sample> valid_samples() {
    return {
        sample("join as a new member", JoinGroupRequest{.group = "billing",
                                                        .member_id = {},
                                                        .session_timeout_ms = 10'000,
                                                        .topics = {"invoices", "payments"}}),
        sample("rejoin", join({"invoices"})),
        sample("join response", joined({{.topic = "invoices", .partitions = {0, 2}},
                                        {.topic = "payments", .partitions = {}}})),
        sample(
            "heartbeat",
            HeartbeatRequest{.group = "billing", .member_id = kMember, .generation = kGeneration}),
        sample("commit",
               commit({{.topic = "invoices", .partition = 0, .offset = 10, .metadata = "batch-7"},
                       {.topic = "invoices", .partition = 2, .offset = 0, .metadata = {}},
                       {.topic = "payments", .partition = 1, .offset = 99, .metadata = {}}})),
        sample("manual commit", CommitOffsetsRequest{.group = "billing",
                                                     .member_id = {},
                                                     .generation = 0,
                                                     .entries = commit_entries(2)}),
        sample("fetch every committed position", FetchCommittedOffsetsRequest{.group = "billing"}),
        sample("fetch some committed positions",
               FetchCommittedOffsetsRequest{.group = "billing", .partitions = topic_partitions(5)}),
        sample(
            "committed positions",
            FetchCommittedOffsetsResponse{
                .entries = {{.topic = "invoices", .partition = 0, .offset = 10, .metadata = "m"},
                            {.topic = "invoices", .partition = 1, .offset = {}, .metadata = {}}}}),
        sample("leave", LeaveGroupRequest{.group = "billing", .member_id = kMember}),
        sample("empty response", EmptyResponse{}),
    };
}

test::LimitTable limits() {
    test::LimitTable table;
    const auto text = [](std::size_t n) { return std::string(n, 'x'); };

    table.add("JoinGroup group", kMaxNameSize, [&](std::size_t n) {
        JoinGroupRequest m = join({"a"});
        m.group = text(n);
        return m;
    });
    table.add("Heartbeat group", kMaxNameSize, [&](std::size_t n) {
        return HeartbeatRequest{.group = text(n), .member_id = kMember, .generation = 1};
    });
    table.add("CommitOffsets group", kMaxNameSize, [&](std::size_t n) {
        CommitOffsetsRequest m = commit(commit_entries(1));
        m.group = text(n);
        return m;
    });
    table.add("FetchCommittedOffsets group", kMaxNameSize,
              [&](std::size_t n) { return FetchCommittedOffsetsRequest{.group = text(n)}; });
    table.add("LeaveGroup group", kMaxNameSize, [&](std::size_t n) {
        return LeaveGroupRequest{.group = text(n), .member_id = kMember};
    });

    table.add("JoinGroup member_id", kMaxMemberIdSize, [&](std::size_t n) {
        JoinGroupRequest m = join({"a"});
        m.member_id = text(n);
        return m;
    });
    table.add("JoinGroup response member_id", kMaxMemberIdSize, [&](std::size_t n) {
        JoinGroupResponse m = joined({});
        m.member_id = text(n);
        return m;
    });
    table.add("Heartbeat member_id", kMaxMemberIdSize, [&](std::size_t n) {
        return HeartbeatRequest{.group = "g", .member_id = text(n), .generation = 1};
    });
    table.add("CommitOffsets member_id", kMaxMemberIdSize, [&](std::size_t n) {
        CommitOffsetsRequest m = commit(commit_entries(1));
        m.member_id = text(n);
        return m;
    });
    table.add("LeaveGroup member_id", kMaxMemberIdSize,
              [&](std::size_t n) { return LeaveGroupRequest{.group = "g", .member_id = text(n)}; });

    table.add("subscribed topics", kMaxSubscribedTopics,
              [](std::size_t n) { return join(topic_names(n)); });
    table.add("subscribed topic name", kMaxNameSize,
              [&](std::size_t n) { return join({text(n)}); });
    table.add("assigned topics", kMaxSubscribedTopics, [](std::size_t n) {
        std::vector<TopicAssignment> assignment;
        for (const std::string& name : topic_names(n)) {
            assignment.push_back({.topic = name, .partitions = {0}});
        }
        return joined(std::move(assignment));
    });
    table.add("assigned topic name", kMaxNameSize,
              [&](std::size_t n) { return joined({{.topic = text(n), .partitions = {0}}}); });
    table.add("assigned partitions", kMaxPartitionsPerTopic, [](std::size_t n) {
        return joined({{.topic = "a", .partitions = partition_indexes(n)}});
    });

    table.add("commit entries", kMaxCommitEntries,
              [](std::size_t n) { return commit(commit_entries(n)); });
    table.add("commit topic name", kMaxNameSize, [&](std::size_t n) {
        return commit({{.topic = text(n), .partition = 0, .offset = 1, .metadata = {}}});
    });
    table.add("commit metadata", kMaxCommitMetadataSize, [&](std::size_t n) {
        return commit({{.topic = "a", .partition = 0, .offset = 1, .metadata = text(n)}});
    });

    table.add("requested partitions", kMaxCommitEntries, [](std::size_t n) {
        return FetchCommittedOffsetsRequest{.group = "g", .partitions = topic_partitions(n)};
    });
    table.add("requested topic name", kMaxNameSize, [&](std::size_t n) {
        return FetchCommittedOffsetsRequest{.group = "g",
                                            .partitions = {{.topic = text(n), .partition = 0}}};
    });
    table.add("committed offsets", kMaxCommitEntries, [](std::size_t n) {
        return FetchCommittedOffsetsResponse{.entries = committed_offsets(n)};
    });
    table.add("committed topic name", kMaxNameSize, [&](std::size_t n) {
        return FetchCommittedOffsetsResponse{
            .entries = {{.topic = text(n), .partition = 0, .offset = 1, .metadata = {}}}};
    });
    table.add("committed metadata", kMaxCommitMetadataSize, [&](std::size_t n) {
        return FetchCommittedOffsetsResponse{
            .entries = {{.topic = "a", .partition = 0, .offset = 1, .metadata = text(n)}}};
    });
    return table;
}

std::vector<Sample> invalid_samples() {
    return {
        sample("subscription out of order", join({"b", "a"})),
        sample("subscription with a duplicate", join({"a", "a"})),
        sample("join response without a member id",
               JoinGroupResponse{.member_id = {}, .generation = 1, .session_timeout_ms = 1}),
        sample("join response with generation 0",
               JoinGroupResponse{.member_id = kMember, .generation = 0, .session_timeout_ms = 1}),
        sample("assignment out of order",
               joined({{.topic = "b", .partitions = {0}}, {.topic = "a", .partitions = {0}}})),
        sample("assignment with a duplicate topic",
               joined({{.topic = "a", .partitions = {0}}, {.topic = "a", .partitions = {1}}})),
        sample("assigned partitions out of order", joined({{.topic = "a", .partitions = {2, 1}}})),
        sample("assigned partition twice", joined({{.topic = "a", .partitions = {1, 1}}})),
        sample("commit entries out of order",
               [] {
                   std::vector<CommitEntry> entries = commit_entries(3);
                   std::swap(entries[0], entries[2]);
                   return commit(std::move(entries));
               }()),
        sample("commit of one partition twice",
               [] {
                   std::vector<CommitEntry> entries = commit_entries(2);
                   entries[1].partition = entries[0].partition;
                   return commit(std::move(entries));
               }()),
        sample("requested partitions out of order",
               [] {
                   std::vector<TopicPartition> partitions = topic_partitions(5);
                   std::swap(partitions[1], partitions[4]);
                   return FetchCommittedOffsetsRequest{.group = "g",
                                                       .partitions = std::move(partitions)};
               }()),
        sample("committed offsets out of order",
               [] {
                   std::vector<CommittedOffset> entries = committed_offsets(2);
                   std::swap(entries[0], entries[1]);
                   return FetchCommittedOffsetsResponse{.entries = std::move(entries)};
               }()),
        sample("metadata without a committed offset",
               FetchCommittedOffsetsResponse{
                   .entries = {{.topic = "a", .partition = 0, .offset = {}, .metadata = "m"}}}),
    };
}

TEST(GroupMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
    test::expect_round_trips(limits().at_limit);
}

TEST(GroupMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
    test::expect_exact_length(limits().at_limit);
}

TEST(GroupMessages, EveryLimitAdmitsExactlyItsValue) {
    test::expect_rejected(limits().over_limit);
}

TEST(GroupMessages, InvalidValuesAreRejectedOnBothSides) {
    test::expect_rejected(invalid_samples());
}

TEST(GroupMessages, HostileListCountsAreRejectedWithoutAllocating) {
    test::expect_hostile_counts_rejected({
        sample("subscription", join({})),
        sample("assignment", joined({})),
        sample("assigned partitions", joined({{.topic = "a", .partitions = {}}})),
        sample("commit entries", commit({})),
        sample("requested partitions", FetchCommittedOffsetsRequest{.group = "g"}),
        sample("committed offsets", FetchCommittedOffsetsResponse{}),
    });
}

TEST(GroupMessages, CommitOffsetsLayout) {
    Bytes body;
    ByteWriter w(body);
    CommitOffsetsRequest{.group = "g",
                         .member_id = "m",
                         .generation = 2,
                         .entries = {{.topic = "t", .partition = 1, .offset = 5, .metadata = "x"}}}
        .encode(w);
    EXPECT_EQ(body, hex({0x01, 0x00, 'g',                                 // group
                         0x01, 0x00, 'm',                                 // member_id
                         0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  // generation
                         0x01, 0x00, 0x00, 0x00,                          // one entry
                         0x01, 0x00, 't',                                 //   topic
                         0x01, 0x00, 0x00, 0x00,                          //   partition
                         0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  //   offset
                         0x01, 0x00, 'x'}));                              //   metadata
}

}  // namespace
}  // namespace rivet::protocol
