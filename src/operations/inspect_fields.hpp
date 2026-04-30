#pragma once

// Field-by-field readers for the fixed layouts of the data-directory files
// that rivet-admin inspect shows (docs/contracts/storage-format.md and
// metadata.md): segment headers, index files, recovery checkpoints, repair
// intents and the snapshot header.
//
// The storage and catalog decoders are the authority on whether a file is
// valid, but they stop at the first problem and keep no partial result.
// These readers do the opposite: they read every field that is present,
// compute the checksums the file claims, and record exactly where they had
// to stop and why, so a damaged file can still be looked at. They never
// judge validity beyond that; inspect pairs them with the authoritative
// decoders.
//
// Pure functions of their input. Memory is bounded by the input and by
// `limit`, the number of repeated elements (entries, steps) kept.

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "base/bytes.hpp"

namespace rivet::operations {

// Where reading stopped before the end of the input, and why.
struct DecodeStop {
    std::uint64_t position = 0;
    std::string reason{};

    friend bool operator==(const DecodeStop&, const DecodeStop&) = default;
};

// The 32-byte segment header (storage-format.md, "Segment file").
struct SegmentHeaderFields {
    bool complete = false;  // all 32 bytes were present
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t flags = 0;
    std::uint64_t base_offset = 0;
    std::int64_t created_ms = 0;
    std::uint32_t reserved = 0;
    std::uint32_t stored_crc = 0;
    std::uint32_t computed_crc = 0;  // over bytes [0, 28)
    std::optional<DecodeStop> stop{};
};

[[nodiscard]] SegmentHeaderFields read_segment_header_fields(ByteSpan data);

struct IndexEntryFields {
    std::uint32_t relative_offset = 0;
    std::uint32_t position = 0;
    std::int64_t max_timestamp_ms = 0;

    friend bool operator==(const IndexEntryFields&, const IndexEntryFields&) = default;
};

// An index file (storage-format.md, "Index file").
struct IndexFields {
    bool header_complete = false;
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t flags = 0;
    std::uint64_t base_offset = 0;
    std::uint32_t entry_count = 0;
    std::uint32_t segment_size = 0;
    std::uint32_t stored_entries_crc = 0;
    std::uint32_t stored_header_crc = 0;
    std::uint32_t computed_header_crc = 0;    // over bytes [0, 28)
    std::uint32_t computed_entries_crc = 0;   // over the entry bytes present
    std::uint64_t entries_present = 0;        // whole entries in the file
    std::vector<IndexEntryFields> entries{};  // the first `limit` of them
    // The first entry that does not increase in both offset and position.
    std::optional<std::uint64_t> first_non_monotonic{};
    std::uint64_t trailing_bytes = 0;  // after the declared entries
    std::optional<DecodeStop> stop{};
};

[[nodiscard]] IndexFields read_index_fields(ByteSpan data, std::size_t limit);

struct ProducerBatchFields {
    std::uint64_t producer_id = 0;
    std::uint16_t epoch = 0;
    std::uint32_t base_sequence = 0;
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;

    friend bool operator==(const ProducerBatchFields&, const ProducerBatchFields&) = default;
};

// A recovery checkpoint (storage-format.md, "Recovery checkpoint file").
struct CheckpointFields {
    bool header_complete = false;  // magic through next_offset
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t flags = 0;
    std::uint64_t base_offset = 0;
    std::uint64_t durable_size = 0;
    std::uint64_t next_offset = 0;
    std::uint32_t entry_count = 0;
    std::uint64_t entries_present = 0;
    std::vector<IndexEntryFields> entries{};  // the first `limit`
    std::optional<std::uint64_t> first_non_monotonic{};
    std::uint32_t producer_count = 0;
    std::uint64_t producers_present = 0;
    std::vector<ProducerBatchFields> producers{};  // the first `limit`
    bool crc_present = false;
    std::uint32_t stored_crc = 0;
    std::uint32_t computed_crc = 0;  // over every byte before the stored CRC
    std::uint64_t trailing_bytes = 0;
    std::optional<DecodeStop> stop{};
};

[[nodiscard]] CheckpointFields read_checkpoint_fields(ByteSpan data, std::size_t limit);

struct RepairStepFields {
    std::uint8_t action = 0;
    std::uint8_t reserved = 0;
    std::uint16_t header_flags = 0;
    std::uint64_t source = 0;
    std::uint64_t target = 0;
    std::uint64_t begin = 0;
    std::uint64_t end = 0;
    std::uint64_t header_base_offset = 0;
    std::int64_t header_created_ms = 0;
    std::uint32_t crc = 0;

    friend bool operator==(const RepairStepFields&, const RepairStepFields&) = default;
};

// A REPAIR intent (src/storage/repair_apply.hpp documents the encoding).
struct RepairIntentFields {
    bool header_complete = false;  // magic, version, flags
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t flags = 0;
    std::optional<std::string> quarantine{};
    std::uint32_t step_count = 0;
    std::uint64_t steps_present = 0;
    std::vector<RepairStepFields> steps{};  // the first `limit`
    bool crc_present = false;
    std::uint32_t stored_crc = 0;
    std::uint32_t computed_crc = 0;
    std::uint64_t trailing_bytes = 0;
    std::optional<DecodeStop> stop{};
};

[[nodiscard]] RepairIntentFields read_repair_intent_fields(ByteSpan data, std::size_t limit);

// The fixed part of meta/snapshot (metadata.md, "Snapshot").
struct SnapshotHeaderFields {
    bool complete = false;
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t flags = 0;
    std::uint64_t applied_offset = 0;
    std::uint32_t payload_length = 0;
    std::uint32_t stored_payload_crc = 0;
    std::uint64_t payload_present = 0;       // payload bytes in the file, at most payload_length
    std::uint32_t computed_payload_crc = 0;  // over the payload bytes present
    std::uint64_t trailing_bytes = 0;
    std::optional<DecodeStop> stop{};
};

inline constexpr std::size_t kSnapshotHeaderSize = 24;

[[nodiscard]] SnapshotHeaderFields read_snapshot_header_fields(ByteSpan data);

// The four magic bytes of a field as text ("RVSG"), with anything that is
// not printable ASCII as '.'.
[[nodiscard]] std::string magic_text(std::uint32_t magic);

// `data` with printable ASCII kept and everything else escaped (\n, \t, \\,
// \xNN), cut to `max_bytes` input bytes with "..." appended when cut.
[[nodiscard]] std::string escape_bytes(ByteSpan data, std::size_t max_bytes);

}  // namespace rivet::operations
