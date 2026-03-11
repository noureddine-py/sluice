#pragma once

// Value types of the Rivet client SDK: topics, records, messages, offsets and
// consumer-group positions. Every type here is a plain copyable struct that
// owns its data; none refers to a connection or to SDK internals.
//
// Vocabulary and semantics are those of docs/contracts/delivery.md and
// docs/contracts/consumer-groups.md. In particular a committed position is
// always the *next offset to read*: after processing offsets 0..9, commit 10.
//
// Keys, values and header values are arbitrary bytes held in std::string;
// they need not be text.

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace rivet {

// The acknowledgement level of a topic (delivery.md section 4).
enum class Durability : std::uint8_t {
    fsync,        // acknowledged once durable (fdatasync)
    os_buffered,  // acknowledged once written to the operating system
};

// The level a publish reached when it was acknowledged.
enum class AckLevel : std::uint8_t {
    written,  // handed to the operating system; lost on an OS crash
    durable,  // covered by a successful fdatasync
};

enum class PartitionState : std::uint8_t { healthy, failed };

// How a producer encodes the records of a batch (storage-format.md,
// "Compressed batches"). Consumers decompress transparently.
enum class Compression : std::uint8_t { none, zstd };

[[nodiscard]] std::string_view to_string(Durability durability) noexcept;
[[nodiscard]] std::string_view to_string(AckLevel level) noexcept;
[[nodiscard]] std::string_view to_string(PartitionState state) noexcept;
[[nodiscard]] std::string_view to_string(Compression compression) noexcept;

// ---- Topics ----

// A topic's effective configuration. Retention values of -1 mean unlimited.
struct TopicConfig {
    Durability durability = Durability::fsync;
    std::int64_t retention_ms = -1;
    std::int64_t retention_bytes = -1;
    std::uint64_t segment_bytes = 0;
    std::int64_t segment_ms = 0;
    std::uint32_t max_batch_bytes = 0;

    friend bool operator==(const TopicConfig&, const TopicConfig&) = default;
};

// Configuration for a new topic. A field left empty takes the server's
// default (rivetd's [topic_defaults]).
struct TopicSettings {
    std::optional<Durability> durability{};
    std::optional<std::int64_t> retention_ms{};
    std::optional<std::int64_t> retention_bytes{};
    std::optional<std::uint64_t> segment_bytes{};
    std::optional<std::int64_t> segment_ms{};
    std::optional<std::uint32_t> max_batch_bytes{};

    friend bool operator==(const TopicSettings&, const TopicSettings&) = default;
};

struct PartitionInfo {
    std::uint32_t index = 0;
    std::uint64_t log_start_offset = 0;  // smallest offset still readable
    std::uint64_t high_watermark = 0;    // one past the last visible offset
    PartitionState state = PartitionState::healthy;
    std::uint64_t size_bytes = 0;

    friend bool operator==(const PartitionInfo&, const PartitionInfo&) = default;
};

struct TopicInfo {
    std::uint64_t topic_id = 0;  // informational; requests use names
    std::string name{};
    TopicConfig config{};
    std::vector<PartitionInfo> partitions{};  // partitions[i].index == i

    friend bool operator==(const TopicInfo&, const TopicInfo&) = default;
};

struct TopicSummary {
    std::string name{};
    std::uint64_t topic_id = 0;
    std::uint32_t partitions = 0;

    friend bool operator==(const TopicSummary&, const TopicSummary&) = default;
};

// One page of a topic listing, sorted by name. When `more` is set, ask again
// with start_after = topics.back().name.
struct TopicPage {
    std::vector<TopicSummary> topics{};
    bool more = false;
};

// ---- Records and messages ----

struct Header {
    std::string name{};
    std::string value{};

    friend bool operator==(const Header&, const Header&) = default;
};

// A record to publish.
struct Record {
    std::optional<std::string> key{};
    std::string value{};
    std::vector<Header> headers{};
    // Milliseconds since the Unix epoch; empty means the wall clock when the
    // record is encoded.
    std::optional<std::int64_t> timestamp_ms{};

    friend bool operator==(const Record&, const Record&) = default;
};

// A record read from a partition. Owns all of its data.
struct Message {
    std::string topic{};
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
    std::int64_t timestamp_ms = 0;
    std::optional<std::string> key{};
    std::vector<Header> headers{};
    std::string value{};

    friend bool operator==(const Message&, const Message&) = default;
};

// ---- Publish, fetch and offsets ----

// The acknowledgement of one published batch: record i of the batch has
// offset base_offset + i.
struct PublishResult {
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;
    AckLevel ack_level = AckLevel::durable;

    friend bool operator==(const PublishResult&, const PublishResult&) = default;
};

struct FetchOptions {
    // Byte budget for the batches returned (delivery.md section 11). The
    // server returns at least one whole batch if one is available, even when
    // it alone exceeds the budget.
    std::uint32_t max_bytes = 1U << 20U;
    // How long the server may wait for data when the offset is at the high
    // watermark. At most 30 s.
    std::chrono::milliseconds max_wait{0};
};

struct FetchResult {
    // In offset order, starting at the requested offset. Records of the first
    // batch that precede it have been discarded.
    std::vector<Message> messages{};
    // The offset to fetch next: one past the last message, or the requested
    // offset when there were none.
    std::uint64_t next_offset = 0;
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
};

// What list_offsets asks for.
class OffsetQuery {
  public:
    enum class Kind : std::uint8_t { earliest, latest, timestamp };

    // The log start offset.
    [[nodiscard]] static OffsetQuery earliest() noexcept { return OffsetQuery(Kind::earliest, 0); }
    // The high watermark.
    [[nodiscard]] static OffsetQuery latest() noexcept { return OffsetQuery(Kind::latest, 0); }
    // The first offset (in offset order) holding a record timestamped at or
    // after `timestamp_ms`. Record timestamps are producer-supplied and need
    // not be monotonic, so records after the result may be older.
    [[nodiscard]] static OffsetQuery at_timestamp(std::int64_t timestamp_ms) noexcept {
        return OffsetQuery(Kind::timestamp, timestamp_ms);
    }

    [[nodiscard]] Kind kind() const noexcept { return kind_; }
    [[nodiscard]] std::int64_t timestamp_ms() const noexcept { return timestamp_ms_; }

  private:
    OffsetQuery(Kind kind, std::int64_t timestamp_ms) noexcept
        : kind_(kind), timestamp_ms_(timestamp_ms) {}

    Kind kind_;
    std::int64_t timestamp_ms_;
};

struct PartitionOffsets {
    // The answer. Empty only for a timestamp query that no visible record
    // satisfies.
    std::optional<std::uint64_t> offset{};
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
};

// ---- Consumer groups ----

struct TopicPartition {
    std::string topic{};
    std::uint32_t partition = 0;

    friend bool operator==(const TopicPartition&, const TopicPartition&) = default;
    friend auto operator<=>(const TopicPartition&, const TopicPartition&) = default;
};

// The result of joining a group: this member's assignment in `generation`.
struct GroupMembership {
    std::string member_id{};
    std::uint64_t generation = 0;
    std::chrono::milliseconds session_timeout{0};  // the lease granted
    std::vector<TopicPartition> assignment{};      // sorted

    friend bool operator==(const GroupMembership&, const GroupMembership&) = default;
};

// A position to commit: `offset` is the next offset to read.
struct OffsetCommit {
    std::string topic{};
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
    std::string metadata{};  // opaque to the server; at most 1 KiB

    friend bool operator==(const OffsetCommit&, const OffsetCommit&) = default;
};

struct CommittedOffset {
    std::string topic{};
    std::uint32_t partition = 0;
    std::optional<std::uint64_t> offset{};  // empty if the group never committed it
    std::string metadata{};

    friend bool operator==(const CommittedOffset&, const CommittedOffset&) = default;
};

// A consumer group as the coordinator sees it (Client::describe_group).
struct GroupMember {
    std::string member_id{};
    std::chrono::milliseconds lease_remaining{0};
    std::vector<std::string> topics{};         // the subscription
    std::vector<TopicPartition> assignment{};  // in the current generation, sorted

    friend bool operator==(const GroupMember&, const GroupMember&) = default;
};

// A partition the group is assigned or has committed.
struct GroupPosition {
    std::string topic{};
    std::uint32_t partition = 0;
    std::optional<std::uint64_t> committed{};  // the next offset to read; empty if never committed
    std::string metadata{};
    std::uint64_t high_watermark = 0;
    std::optional<std::uint64_t> lag{};  // high_watermark - committed, when committed

    friend bool operator==(const GroupPosition&, const GroupPosition&) = default;
};

struct GroupInfo {
    std::string group{};
    std::uint64_t generation = 0;            // 0 while the group has no members
    std::vector<GroupMember> members{};      // sorted by member_id
    std::vector<GroupPosition> positions{};  // sorted by topic, then partition
};

// ---- Server ----

struct ServerStatus {
    std::string server_version{};
    std::uint64_t incarnation = 0;
    std::chrono::milliseconds uptime{0};
    bool ready = false;
    std::vector<std::string> not_ready_reasons{};  // empty exactly when ready
};

}  // namespace rivet
