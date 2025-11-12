// Metadata-log entry decoding and application on arbitrary bytes
// (docs/contracts/metadata.md, "Entry encoding").
//
// Checked properties for every entry decode_entry() accepts:
//   * encoding it and decoding again gives the same canonical bytes;
//   * applying it to an empty state and to a populated one never crashes,
//     leaves the state unchanged when rejected, and a state it produced
//     survives a snapshot round trip.

#include <cstdint>

#include "base/assert.hpp"
#include "catalog/metadata_codec.hpp"

namespace {

using namespace rivet;
using namespace rivet::catalog;

CatalogState populated_state() {
    CatalogState s;
    s.next_topic_id = 4;
    s.incarnation = 7;
    TopicInfo active{
        .id = 1, .name = "orders", .partitions = 3, .config = TopicConfig{}, .created_ms = 1'000};
    TopicInfo deleting{.id = 2,
                       .name = "old",
                       .partitions = 1,
                       .config = TopicConfig{},
                       .state = TopicState::deleting};
    s.topics.emplace(1, active);
    s.topics.emplace(2, deleting);
    s.positions.emplace(PositionKey{"billing", 1, 0},
                        CommittedPosition{.offset = 42, .generation = 3, .metadata = "m"});
    return s;
}

void apply_to(CatalogState state, const MetadataEntry& entry) {
    const CatalogState before = state;
    if (!apply_entry(state, entry).ok()) {
        RIVET_ASSERT(state == before, "a rejected entry leaves the state unchanged");
        return;
    }
    const Bytes snapshot = encode_snapshot(Snapshot{.state = state, .applied_offset = 9});
    const auto decoded = decode_snapshot(snapshot);
    RIVET_ASSERT(decoded.ok() && decoded->state == state, "the resulting state snapshots");
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const ByteSpan input(reinterpret_cast<const std::byte*>(data), size);  // NOLINT: fuzzer ABI
    const Result<MetadataEntry> entry = decode_entry(input);
    if (!entry.ok()) {
        RIVET_ASSERT(entry.code() == ErrorCode::corrupt_data
                         || entry.code() == ErrorCode::unsupported_format,
                     "decoding fails only with corrupt_data or unsupported_format");
        return 0;
    }
    const Bytes canonical = encode_entry(*entry);
    const Result<MetadataEntry> again = decode_entry(canonical);
    RIVET_ASSERT(again.ok(), "an encoded entry decodes");
    const Bytes twice = encode_entry(*again);
    RIVET_ASSERT(twice == canonical, "encoding is canonical");

    apply_to(CatalogState{}, *entry);
    apply_to(populated_state(), *entry);
    return 0;
}
