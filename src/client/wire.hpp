#pragma once

// Conversions between the public SDK types (include/rivet/types.hpp) and the
// wire messages (src/protocol), and between records and encoded batches.
//
// Batches are built with record::BatchBuilder at the storage format's hard
// caps: the server enforces its configured limits and is the authority on
// them, so the client rejects locally only what no server could accept.

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>
#include <rivet/types.hpp>

#include "base/bytes.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/partition_messages.hpp"
#include "protocol/status_messages.hpp"
#include "protocol/topic_messages.hpp"
#include "record/batch_builder.hpp"
#include "record/batch_format.hpp"

namespace rivet::client {

// ---- Topics, offsets, groups, status ----

[[nodiscard]] protocol::TopicConfigOverrides to_wire(const TopicSettings& settings);
[[nodiscard]] TopicInfo from_wire(const protocol::TopicDescription& description);
[[nodiscard]] TopicPage from_wire(const protocol::ListTopicsResponse& response);
[[nodiscard]] PublishResult from_wire(const protocol::PublishResponse& response);
[[nodiscard]] protocol::OffsetQuery to_wire(OffsetQuery::Kind kind) noexcept;
[[nodiscard]] PartitionOffsets from_wire(const protocol::ListOffsetsResponse& response);
[[nodiscard]] GroupMembership from_wire(const protocol::JoinGroupResponse& response);
[[nodiscard]] std::vector<CommittedOffset> from_wire(
    const protocol::FetchCommittedOffsetsResponse& response);
[[nodiscard]] ServerStatus from_wire(const protocol::ServerStatusResponse& response);
[[nodiscard]] GroupInfo from_wire(std::string_view group,
                                  const protocol::DescribeGroupResponse& response);

// Sorted, duplicate-free wire sets built from caller-supplied lists.
// Duplicate topics in a subscription are merged.
[[nodiscard]] std::vector<std::string> subscription_set(std::span<const std::string> topics);
[[nodiscard]] std::vector<protocol::TopicPartition> partition_set(
    std::span<const TopicPartition> partitions);
// invalid_argument if a partition appears twice: two positions for one
// partition are ambiguous.
[[nodiscard]] Result<std::vector<protocol::CommitEntry>> commit_set(
    std::span<const OffsetCommit> offsets);

// ---- Records ----

// The format's hard caps, with the batch size bounded by `max_batch_bytes`
// (clamped to the format's cap).
[[nodiscard]] record::BatchLimits client_batch_limits(std::uint32_t max_batch_bytes) noexcept;

// The bytes `record` occupies in an encoded batch, as BatchBuilder lays it
// out. Used to account for buffered records.
[[nodiscard]] std::size_t encoded_record_size(const Record& record) noexcept;

// Adds one record; its timestamp defaults to `now_ms`. Errors as
// BatchBuilder::add (record_too_large, resource_exhausted when full).
[[nodiscard]] Status add_record(record::BatchBuilder& builder, const Record& record,
                                std::int64_t now_ms);

// One batch holding `records`, in order. invalid_argument if there are none;
// record_too_large if a record, or the whole batch, exceeds the format's caps.
[[nodiscard]] Result<Bytes> encode_batch(std::span<const Record> records, std::int64_t now_ms);

// Decodes the concatenated batches of a fetch response for one partition and
// returns the records at or after `start_offset`, owning their data. Every
// batch is checked (structure and checksum) before its records are read, and
// a compressed batch is decompressed one at a time, bounded by the format's
// cap on a batch's uncompressed size; a response that fails is
// protocol_error.
[[nodiscard]] Result<std::vector<Message>> decode_messages(std::string_view topic,
                                                           std::uint32_t partition,
                                                           std::uint64_t start_offset,
                                                           ByteSpan batches);

}  // namespace rivet::client
