#pragma once

// Consumer-group requests (docs/contracts/wire-protocol.md, section 12.4;
// semantics in docs/contracts/consumer-groups.md): JoinGroup, Heartbeat,
// CommitOffsets, FetchCommittedOffsets and LeaveGroup. Codec shape: see
// body_codec.hpp.
//
// Lists that are sets are sorted strictly ascending (topic names byte-wise,
// then partition), so each has one encoding and duplicates are malformed.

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

inline constexpr std::size_t kMaxMemberIdSize = 64;
// The wire cap on a subscription. The coordinator's policy limit is lower
// (100, consumer-groups.md §2) and fails with resource_exhausted, so that
// limit stays a request-level error rather than a malformed body.
inline constexpr std::size_t kMaxSubscribedTopics = 1'000;
// Bounds the entries of CommitOffsets and of both FetchCommittedOffsets bodies.
inline constexpr std::size_t kMaxCommitEntries = 10'000;
// Equal to catalog::kMaxCommitMetadataBytes.
inline constexpr std::size_t kMaxCommitMetadataSize = 1024;

struct TopicAssignment {
    std::string topic{};
    std::vector<std::uint32_t> partitions{};  // strictly ascending

    friend bool operator==(const TopicAssignment&, const TopicAssignment&) = default;
};

struct JoinGroupResponse {
    std::string member_id{};                    // assigned on a first join; never empty
    std::uint64_t generation = 0;               // never 0, which marks manual commits
    std::uint32_t session_timeout_ms = 0;       // the lease actually granted
    std::vector<TopicAssignment> assignment{};  // sorted by topic

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<JoinGroupResponse> decode(ByteSpan body);

    friend bool operator==(const JoinGroupResponse&, const JoinGroupResponse&) = default;
};

struct JoinGroupRequest {
    static constexpr MessageType kType = MessageType::join_group;
    using Response = JoinGroupResponse;

    std::string group{};
    std::string member_id{};  // empty to join as a new member
    std::uint32_t session_timeout_ms = 0;
    std::vector<std::string> topics{};  // the subscription, sorted

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<JoinGroupRequest> decode(ByteSpan body);

    friend bool operator==(const JoinGroupRequest&, const JoinGroupRequest&) = default;
};

struct HeartbeatRequest {
    static constexpr MessageType kType = MessageType::heartbeat;
    using Response = EmptyResponse;

    std::string group{};
    std::string member_id{};
    std::uint64_t generation = 0;

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<HeartbeatRequest> decode(ByteSpan body);

    friend bool operator==(const HeartbeatRequest&, const HeartbeatRequest&) = default;
};

struct CommitEntry {
    std::string topic{};
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;  // the next offset to read (delivery.md §1)
    std::string metadata{};    // opaque to the server

    friend bool operator==(const CommitEntry&, const CommitEntry&) = default;
};

struct CommitOffsetsRequest {
    static constexpr MessageType kType = MessageType::commit_offsets;
    using Response = EmptyResponse;

    std::string group{};
    std::string member_id{};  // empty, with generation 0, for a manual commit
    std::uint64_t generation = 0;
    std::vector<CommitEntry> entries{};  // sorted by (topic, partition)

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<CommitOffsetsRequest> decode(ByteSpan body);

    friend bool operator==(const CommitOffsetsRequest&, const CommitOffsetsRequest&) = default;
};

struct TopicPartition {
    std::string topic{};
    std::uint32_t partition = 0;

    friend bool operator==(const TopicPartition&, const TopicPartition&) = default;
};

struct CommittedOffset {
    std::string topic{};
    std::uint32_t partition = 0;
    std::optional<std::uint64_t> offset{};  // absent if the group never committed
    std::string metadata{};                 // empty when offset is absent

    friend bool operator==(const CommittedOffset&, const CommittedOffset&) = default;
};

struct FetchCommittedOffsetsResponse {
    std::vector<CommittedOffset> entries{};  // sorted by (topic, partition)

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<FetchCommittedOffsetsResponse> decode(ByteSpan body);

    friend bool operator==(const FetchCommittedOffsetsResponse&,
                           const FetchCommittedOffsetsResponse&) = default;
};

struct FetchCommittedOffsetsRequest {
    static constexpr MessageType kType = MessageType::fetch_committed_offsets;
    using Response = FetchCommittedOffsetsResponse;

    std::string group{};
    // Sorted by (topic, partition). Empty asks for every position the group
    // has committed.
    std::vector<TopicPartition> partitions{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<FetchCommittedOffsetsRequest> decode(ByteSpan body);

    friend bool operator==(const FetchCommittedOffsetsRequest&,
                           const FetchCommittedOffsetsRequest&) = default;
};

// Bounds the members of a DescribeGroup response. Above the coordinator's
// default membership limit; a larger group fails with resource_exhausted.
inline constexpr std::size_t kMaxDescribedMembers = 10'000;

struct GroupMember {
    std::string member_id{};  // 1 to 64 bytes
    std::uint32_t lease_remaining_ms = 0;
    std::vector<std::string> topics{};          // the subscription, sorted
    std::vector<TopicAssignment> assignment{};  // sorted by topic

    friend bool operator==(const GroupMember&, const GroupMember&) = default;
};

// A partition the group is assigned or has committed.
struct GroupPosition {
    std::string topic{};
    std::uint32_t partition = 0;
    std::optional<std::uint64_t> committed{};  // the next offset to read; absent if never committed
    std::string metadata{};                    // empty when committed is absent
    std::uint64_t high_watermark = 0;
    // high_watermark minus committed, present exactly when committed is.
    std::optional<std::uint64_t> lag{};

    friend bool operator==(const GroupPosition&, const GroupPosition&) = default;
};

struct DescribeGroupResponse {
    std::uint64_t generation = 0;            // 0 while the group has no members
    std::vector<GroupMember> members{};      // sorted by member_id
    std::vector<GroupPosition> positions{};  // sorted by (topic, partition)

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<DescribeGroupResponse> decode(ByteSpan body);

    friend bool operator==(const DescribeGroupResponse&, const DescribeGroupResponse&) = default;
};

// Members, generation, assignment and committed positions with their lag.
// not_found if the group has neither members nor committed positions.
struct DescribeGroupRequest {
    static constexpr MessageType kType = MessageType::describe_group;
    using Response = DescribeGroupResponse;

    std::string group{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<DescribeGroupRequest> decode(ByteSpan body);

    friend bool operator==(const DescribeGroupRequest&, const DescribeGroupRequest&) = default;
};

struct LeaveGroupRequest {
    static constexpr MessageType kType = MessageType::leave_group;
    using Response = EmptyResponse;

    std::string group{};
    std::string member_id{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<LeaveGroupRequest> decode(ByteSpan body);

    friend bool operator==(const LeaveGroupRequest&, const LeaveGroupRequest&) = default;
};

}  // namespace rivet::protocol
