#pragma once

// Topic administration (docs/contracts/wire-protocol.md, section 12.2):
// CreateTopic, DeleteTopic, DescribeTopic and ListTopics. Codec shape: see
// body_codec.hpp.
//
// These are wire types. The server maps them to and from the catalog's
// TopicConfig and TopicInfo; the protocol library does not depend on the
// catalog, because the client SDK links it.

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/body_codec.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

enum class Durability : std::uint8_t { fsync = 1, os_buffered = 2 };
enum class PartitionState : std::uint8_t { healthy = 1, failed = 2 };

// Retention fields hold kUnlimited or a positive value.
inline constexpr std::int64_t kUnlimited = -1;

inline constexpr std::size_t kMaxListedTopics = 10'000;

// A topic's effective configuration (metadata.md, "topic config"). Ranges
// other than retention's sign are value rules checked by the server.
struct TopicConfig {
    Durability durability{};
    std::int64_t retention_ms = kUnlimited;
    std::int64_t retention_bytes = kUnlimited;
    std::uint64_t segment_bytes = 0;
    std::int64_t segment_ms = 0;
    std::uint32_t max_batch_bytes = 0;

    [[nodiscard]] Status validate() const;

    friend bool operator==(const TopicConfig&, const TopicConfig&) = default;
};

// Configuration for a new topic. An absent field takes the server's default.
struct TopicConfigOverrides {
    std::optional<Durability> durability{};
    std::optional<std::int64_t> retention_ms{};
    std::optional<std::int64_t> retention_bytes{};
    std::optional<std::uint64_t> segment_bytes{};
    std::optional<std::int64_t> segment_ms{};
    std::optional<std::uint32_t> max_batch_bytes{};

    [[nodiscard]] Status validate() const;

    friend bool operator==(const TopicConfigOverrides&, const TopicConfigOverrides&) = default;
};

struct PartitionStatus {
    std::uint32_t index = 0;
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;  // at least log_start_offset
    PartitionState state{};
    std::uint64_t size_bytes = 0;

    [[nodiscard]] Status validate() const;

    friend bool operator==(const PartitionStatus&, const PartitionStatus&) = default;
};

// The response body of CreateTopic and DescribeTopic.
struct TopicDescription {
    std::uint64_t topic_id = 0;
    std::string name{};
    TopicConfig config{};
    std::vector<PartitionStatus> partitions{};  // partitions[i].index == i

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<TopicDescription> decode(ByteSpan body);

    friend bool operator==(const TopicDescription&, const TopicDescription&) = default;
};

struct CreateTopicRequest {
    static constexpr MessageType kType = MessageType::create_topic;
    using Response = TopicDescription;

    std::string name{};
    std::uint32_t partitions = 0;
    TopicConfigOverrides config{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<CreateTopicRequest> decode(ByteSpan body);

    friend bool operator==(const CreateTopicRequest&, const CreateTopicRequest&) = default;
};

struct DeleteTopicRequest {
    static constexpr MessageType kType = MessageType::delete_topic;
    using Response = EmptyResponse;

    std::string name{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<DeleteTopicRequest> decode(ByteSpan body);

    friend bool operator==(const DeleteTopicRequest&, const DeleteTopicRequest&) = default;
};

struct DescribeTopicRequest {
    static constexpr MessageType kType = MessageType::describe_topic;
    using Response = TopicDescription;

    std::string name{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<DescribeTopicRequest> decode(ByteSpan body);

    friend bool operator==(const DescribeTopicRequest&, const DescribeTopicRequest&) = default;
};

// Changes a topic's mutable settings: retention_ms, retention_bytes,
// segment_ms and max_batch_bytes. An absent field keeps its value. Setting
// durability or segment_bytes to anything but their current values fails
// with invalid_argument (a value rule: they are fixed at creation), and so
// does a request that changes nothing.
struct AlterTopicConfigRequest {
    static constexpr MessageType kType = MessageType::alter_topic_config;
    using Response = TopicDescription;

    std::string name{};
    TopicConfigOverrides config{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<AlterTopicConfigRequest> decode(ByteSpan body);

    friend bool operator==(const AlterTopicConfigRequest&,
                           const AlterTopicConfigRequest&) = default;
};

// Raises a topic's partition count to `partitions` (delivery.md section 14).
// A count that is not larger than the current one, or above 1024, fails
// with invalid_argument (a value rule).
struct CreatePartitionsRequest {
    static constexpr MessageType kType = MessageType::create_partitions;
    using Response = TopicDescription;

    std::string name{};
    std::uint32_t partitions = 0;

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<CreatePartitionsRequest> decode(ByteSpan body);

    friend bool operator==(const CreatePartitionsRequest&,
                           const CreatePartitionsRequest&) = default;
};

struct TopicSummary {
    std::string name{};
    std::uint64_t topic_id = 0;
    std::uint32_t partitions = 0;

    friend bool operator==(const TopicSummary&, const TopicSummary&) = default;
};

struct ListTopicsResponse {
    // More topics match after the last one listed; ask again with
    // start_after set to its name. Implies `topics` is not empty.
    bool more = false;
    std::vector<TopicSummary> topics{};  // sorted by name, no duplicates

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<ListTopicsResponse> decode(ByteSpan body);

    friend bool operator==(const ListTopicsResponse&, const ListTopicsResponse&) = default;
};

struct ListTopicsRequest {
    static constexpr MessageType kType = MessageType::list_topics;
    using Response = ListTopicsResponse;

    std::string prefix{};       // only names starting with this; empty matches all
    std::string start_after{};  // only names after this one; empty starts at the beginning

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<ListTopicsRequest> decode(ByteSpan body);

    friend bool operator==(const ListTopicsRequest&, const ListTopicsRequest&) = default;
};

}  // namespace rivet::protocol
