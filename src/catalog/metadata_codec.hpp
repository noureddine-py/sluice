#pragma once

// Catalog state, metadata-log entries and the snapshot encoding
// (docs/contracts/metadata.md). Everything here is pure: encoding, decoding
// and applying entries touch no files, which keeps replay deterministic and
// directly testable.

#include <compare>
#include <cstdint>
#include <map>
#include <string>
#include <variant>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "catalog/topic.hpp"

namespace rivet::catalog {

struct CommittedPosition {
    std::uint64_t offset = 0;  // next offset to read
    std::uint64_t generation = 0;
    std::string metadata;
    std::int64_t commit_time_ms = 0;

    friend bool operator==(const CommittedPosition&, const CommittedPosition&) = default;
};

struct PositionKey {
    std::string group;
    std::uint64_t topic_id = 0;
    std::uint32_t partition = 0;

    friend auto operator<=>(const PositionKey&, const PositionKey&) = default;
};

struct CatalogState {
    std::uint64_t next_topic_id = 1;
    std::uint64_t incarnation = 0;
    std::map<std::uint64_t, TopicInfo> topics;
    std::map<PositionKey, CommittedPosition> positions;

    [[nodiscard]] const TopicInfo* find_topic(std::string_view name) const;
    [[nodiscard]] const TopicInfo* find_topic(std::uint64_t id) const;

    friend bool operator==(const CatalogState&, const CatalogState&) = default;
};

struct ServerStarted {
    std::uint64_t incarnation = 0;
};
struct TopicCreated {
    TopicInfo topic;
};
struct TopicConfigUpdated {
    std::uint64_t topic_id = 0;
    TopicConfig config;
};
struct TopicDeleting {
    std::uint64_t topic_id = 0;
};
struct TopicDeleted {
    std::uint64_t topic_id = 0;
};
// A topic's partition count grows to `partitions`; it never shrinks.
struct TopicPartitionsAdded {
    std::uint64_t topic_id = 0;
    std::uint32_t partitions = 0;
};
struct OffsetCommit {
    std::uint64_t topic_id = 0;
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
    std::uint64_t generation = 0;
    std::string metadata;
};
struct OffsetsCommitted {
    std::string group;
    std::int64_t commit_time_ms = 0;
    std::vector<OffsetCommit> commits;
};

using MetadataEntry = std::variant<ServerStarted, TopicCreated, TopicConfigUpdated, TopicDeleting,
                                   TopicDeleted, OffsetsCommitted, TopicPartitionsAdded>;

[[nodiscard]] Bytes encode_entry(const MetadataEntry& entry);
// corrupt_data for malformed input; unsupported_format for an entry type this
// build does not know (written by a newer server).
[[nodiscard]] Result<MetadataEntry> decode_entry(ByteSpan data);

// Checks that an entry is consistent with the state (for example, a deletion
// must name a topic that is being deleted). An inconsistency means the log is
// not one this catalog could have written and is reported as corrupt_data.
[[nodiscard]] Status check_entry(const CatalogState& state, const MetadataEntry& entry);

// Applies an entry that check_entry accepted.
void apply_checked_entry(CatalogState& state, const MetadataEntry& entry);

// check_entry followed by apply_checked_entry. On failure `state` is
// unchanged.
[[nodiscard]] Status apply_entry(CatalogState& state, const MetadataEntry& entry);

inline constexpr std::uint32_t kSnapshotMagic = 0x4E535652;  // "RVSN"
inline constexpr std::uint16_t kSnapshotVersion = 1;

struct Snapshot {
    CatalogState state;
    std::uint64_t applied_offset = 0;  // first metadata-log offset not reflected
};

[[nodiscard]] Bytes encode_snapshot(const Snapshot& snapshot);
[[nodiscard]] Result<Snapshot> decode_snapshot(ByteSpan data);

}  // namespace rivet::catalog
