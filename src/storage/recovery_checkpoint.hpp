#pragma once

// Recovery checkpoint of a partition's active segment
// (docs/contracts/storage-format.md, "Recovery checkpoint file"; ADR 0007).
//
// Sealed segments are recovered from their index with a scan of at most one
// index interval. The active segment has no index on disk, so without a
// checkpoint startup scans it from its first batch: up to segment_bytes per
// partition. A checkpoint records, for a prefix of the active segment known
// to be durable, what that scan would produce - the sparse index and the
// producer deduplication state - so startup scans only from the last
// checkpointed index entry. It is derived data in one direction only: a
// checkpoint that is missing or fails its own checks is ignored and the
// segment scanned in full; a valid checkpoint whose durable prefix the log
// does not match means durable records were damaged, and the partition
// fails rather than truncating them as a torn tail.
//
// Encoding (little-endian), file "<base offset, 20 digits>.ckp":
//
//   u32 magic "RVCK"   u16 version = 1   u16 flags = 0
//   u64 base_offset    u64 durable_size  u64 next_offset
//   u32 n, then n index entries (u32 relative_offset, u32 position, i64 max_timestamp_ms)
//   u32 m, then m producer batches
//       (u64 producer_id, u16 epoch, u32 base_sequence, u64 base_offset, u32 record_count)
//   u32 CRC-32C of all preceding bytes

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "storage/offset_index.hpp"
#include "storage/segment_format.hpp"

namespace rivet::storage {

inline constexpr std::uint32_t kCheckpointMagic = 0x4B435652;  // "RVCK"
inline constexpr std::uint16_t kCheckpointVersion = 1;
inline constexpr std::uint64_t kMaxCheckpointBytes = 64ULL << 20U;

[[nodiscard]] std::string checkpoint_file_name(std::uint64_t base_offset);
// Parses "<20 decimal digits>.ckp"; nullopt for any other name.
[[nodiscard]] std::optional<std::uint64_t> parse_checkpoint_file_name(std::string_view name);

struct RecoveryCheckpoint {
    std::uint64_t base_offset = 0;
    // Bytes [0, durable_size) of the segment were durable when the
    // checkpoint was written, and durable_size is a batch boundary.
    std::uint64_t durable_size = kSegmentHeaderSize;
    // The offset after the last batch below durable_size.
    std::uint64_t next_offset = 0;
    // The segment's index entries for batches below durable_size.
    std::vector<IndexEntry> index{};
    // Deduplication state for batches below next_offset: at most the
    // producer window's batches per producer, in offset order.
    std::vector<ProducerBatch> producers{};

    friend bool operator==(const RecoveryCheckpoint&, const RecoveryCheckpoint&) = default;
};

[[nodiscard]] Bytes encode_recovery_checkpoint(const RecoveryCheckpoint& checkpoint);

// corrupt_data for anything malformed or internally inconsistent: checksum,
// base offset other than `expected_base`, entries not monotonic or outside
// the durable prefix, producer batches outside [base_offset, next_offset);
// unsupported_format for another version.
[[nodiscard]] Result<RecoveryCheckpoint> decode_recovery_checkpoint(ByteSpan data,
                                                                    std::uint64_t expected_base);

}  // namespace rivet::storage
