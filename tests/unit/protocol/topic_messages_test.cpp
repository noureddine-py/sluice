#include "protocol/topic_messages.hpp"

#include <cstdint>
#include <format>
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

constexpr std::int64_t kWeekMs = 7LL * 24 * 3600 * 1000;

TopicConfig config() {
    return {.durability = Durability::fsync,
            .retention_ms = kWeekMs,
            .retention_bytes = kUnlimited,
            .segment_bytes = 64ULL << 20U,
            .segment_ms = kWeekMs,
            .max_batch_bytes = 4U << 20U};
}

TopicDescription description(std::size_t partitions) {
    TopicDescription d{.topic_id = 42, .name = "orders", .config = config(), .partitions = {}};
    for (std::uint32_t i = 0; i < partitions; ++i) {
        d.partitions.push_back({.index = i,
                                .log_start_offset = 10ULL * i,
                                .high_watermark = 100ULL * i + 10ULL * i,
                                .state = i == 1 ? PartitionState::failed : PartitionState::healthy,
                                .size_bytes = 4096ULL * i});
    }
    return d;
}

std::vector<TopicSummary> summaries(std::size_t n) {
    std::vector<TopicSummary> topics;
    for (std::uint32_t i = 0; i < n; ++i) {
        topics.push_back({.name = std::format("t{:05}", i), .topic_id = i, .partitions = 1});
    }
    return topics;
}

TopicConfigOverrides every_override() {
    return {.durability = Durability::os_buffered,
            .retention_ms = kUnlimited,
            .retention_bytes = 1ULL << 30U,
            .segment_bytes = 1ULL << 20U,
            .segment_ms = 3'600'000,
            .max_batch_bytes = 1U << 20U};
}

std::vector<Sample> valid_samples() {
    return {
        sample("create with server defaults",
               CreateTopicRequest{.name = "orders", .partitions = 3, .config = {}}),
        sample("create with every override",
               CreateTopicRequest{.name = "orders", .partitions = 3, .config = every_override()}),
        sample("description", description(3)),
        sample("description with os-buffered durability",
               [] {
                   TopicDescription d = description(1);
                   d.config.durability = Durability::os_buffered;
                   d.config.retention_ms = kUnlimited;
                   d.config.retention_bytes = 1;
                   return d;
               }()),
        sample("delete", DeleteTopicRequest{.name = "orders"}),
        sample("describe", DescribeTopicRequest{.name = "orders"}),
        sample("list everything", ListTopicsRequest{}),
        sample("list a page", ListTopicsRequest{.prefix = "ord", .start_after = "orders"}),
        sample("list response, empty", ListTopicsResponse{}),
        sample("list response, more to come",
               ListTopicsResponse{.more = true, .topics = summaries(2)}),
        sample("delete response", EmptyResponse{}),
    };
}

test::LimitTable limits() {
    test::LimitTable table;
    const auto name = [](std::size_t n) { return std::string(n, 'n'); };
    table.add("CreateTopic name", kMaxNameSize, [&](std::size_t n) {
        return CreateTopicRequest{.name = name(n), .partitions = 1, .config = {}};
    });
    table.add("DeleteTopic name", kMaxNameSize,
              [&](std::size_t n) { return DeleteTopicRequest{.name = name(n)}; });
    table.add("DescribeTopic name", kMaxNameSize,
              [&](std::size_t n) { return DescribeTopicRequest{.name = name(n)}; });
    table.add("description name", kMaxNameSize, [&](std::size_t n) {
        TopicDescription d = description(1);
        d.name = name(n);
        return d;
    });
    table.add("description partitions", kMaxPartitionsPerTopic,
              [](std::size_t n) { return description(n); });
    table.add("ListTopics prefix", kMaxNameSize, [&](std::size_t n) {
        return ListTopicsRequest{.prefix = name(n), .start_after = {}};
    });
    table.add("ListTopics start_after", kMaxNameSize, [&](std::size_t n) {
        return ListTopicsRequest{.prefix = {}, .start_after = name(n)};
    });
    table.add("listed topic name", kMaxNameSize, [&](std::size_t n) {
        return ListTopicsResponse{.more = false,
                                  .topics = {{.name = name(n), .topic_id = 1, .partitions = 1}}};
    });
    table.add("listed topics", kMaxListedTopics, [](std::size_t n) {
        return ListTopicsResponse{.more = true, .topics = summaries(n)};
    });
    return table;
}

std::vector<Sample> invalid_samples() {
    const auto with_config = [](auto mutate) {
        TopicDescription d = description(2);
        mutate(d);
        return d;
    };
    const auto with_overrides = [](auto mutate) {
        CreateTopicRequest r{.name = "orders", .partitions = 1, .config = {}};
        mutate(r.config);
        return r;
    };
    return {
        sample("durability 0", with_config([](TopicDescription& d) {
                   d.config.durability = static_cast<Durability>(0);
               })),
        sample("durability past the last value", with_config([](TopicDescription& d) {
                   d.config.durability = static_cast<Durability>(3);
               })),
        sample("retention_ms 0",
               with_config([](TopicDescription& d) { d.config.retention_ms = 0; })),
        sample("retention_bytes -2",
               with_config([](TopicDescription& d) { d.config.retention_bytes = -2; })),
        sample("partition state 0", with_config([](TopicDescription& d) {
                   d.partitions[0].state = static_cast<PartitionState>(0);
               })),
        sample("partition state past the last value", with_config([](TopicDescription& d) {
                   d.partitions[1].state = static_cast<PartitionState>(3);
               })),
        sample("log start above high watermark", with_config([](TopicDescription& d) {
                   d.partitions[1].log_start_offset = d.partitions[1].high_watermark + 1;
               })),
        sample("partition entry out of place",
               with_config([](TopicDescription& d) { d.partitions[1].index = 2; })),
        sample("override durability 0", with_overrides([](TopicConfigOverrides& c) {
                   c.durability = static_cast<Durability>(0);
               })),
        sample("override retention_ms 0",
               with_overrides([](TopicConfigOverrides& c) { c.retention_ms = 0; })),
        sample("override retention_bytes -5",
               with_overrides([](TopicConfigOverrides& c) { c.retention_bytes = -5; })),
        sample("listed topics out of order",
               [] {
                   ListTopicsResponse r{.more = false, .topics = summaries(3)};
                   std::swap(r.topics[0], r.topics[2]);
                   return r;
               }()),
        sample("listed topics duplicated",
               [] {
                   ListTopicsResponse r{.more = false, .topics = summaries(2)};
                   r.topics[1].name = r.topics[0].name;
                   return r;
               }()),
        sample("more after an empty page", ListTopicsResponse{.more = true, .topics = {}}),
    };
}

TEST(TopicMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
    test::expect_round_trips(limits().at_limit);
}

TEST(TopicMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
    test::expect_exact_length(limits().at_limit);
}

TEST(TopicMessages, EveryLimitAdmitsExactlyItsValue) {
    test::expect_rejected(limits().over_limit);
}

TEST(TopicMessages, InvalidValuesAreRejectedOnBothSides) {
    test::expect_rejected(invalid_samples());
}

TEST(TopicMessages, HostileListCountsAreRejectedWithoutAllocating) {
    test::expect_hostile_counts_rejected({
        sample("description", description(0)),
        sample("list response", ListTopicsResponse{}),
    });
}

TEST(TopicMessages, CreateTopicLayout) {
    Bytes body;
    ByteWriter w(body);
    CreateTopicRequest{
        .name = "t",
        .partitions = 2,
        .config = {.durability = Durability::os_buffered, .retention_ms = kUnlimited}}
        .encode(w);
    EXPECT_EQ(body, hex({0x01, 0x00, 't',                                       // name
                         0x02, 0x00, 0x00, 0x00,                                // partitions
                         0x01, 0x02,                                            // durability
                         0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // retention_ms
                         0x00, 0x00, 0x00, 0x00}));  // retention_bytes .. max_batch_bytes absent
}

}  // namespace
}  // namespace rivet::protocol
