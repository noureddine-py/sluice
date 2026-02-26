#pragma once

// Sparse offset/time index for one segment (docs/contracts/storage-format.md,
// "Index file"). The index is derived data: it narrows lookups to a short
// forward scan and is rebuilt from the segment whenever it cannot be trusted.
//
// Not thread-safe; Segment guards it with its mutex.

#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

namespace rivet::storage {

inline constexpr std::uint32_t kIndexMagic = 0x58495652;  // "RVIX"
inline constexpr std::uint16_t kIndexFormatVersion = 1;
inline constexpr std::size_t kIndexHeaderSize = 32;
inline constexpr std::size_t kIndexEntrySize = 16;
inline constexpr std::uint32_t kDefaultIndexIntervalBytes = 4096;

struct IndexEntry {
    std::uint32_t relative_offset = 0;
    std::uint32_t position = 0;
    // Largest record timestamp in the segment up to and including this batch.
    std::int64_t max_timestamp_ms = 0;

    friend bool operator==(const IndexEntry&, const IndexEntry&) = default;
};

class OffsetIndex {
  public:
    OffsetIndex(std::uint64_t base_offset, std::uint32_t interval_bytes) noexcept
        : base_offset_(base_offset), interval_bytes_(interval_bytes) {}

    // Records an appended batch. Must be called for every batch, in order.
    // The first batch is always indexed; later batches once at least
    // `interval_bytes` have been appended since the previous entry.
    void on_batch(std::uint64_t batch_base_offset, std::uint32_t position,
                  std::uint32_t batch_length, std::int64_t batch_max_timestamp_ms);

    // The last entry whose offset is <= `offset`, i.e. the position from which
    // a forward scan reaches the batch containing `offset`. nullopt if the
    // index is empty or `offset` precedes the first entry.
    [[nodiscard]] std::optional<IndexEntry> floor(std::uint64_t offset) const noexcept;

    // The entry from which a forward scan finds the first batch with a
    // timestamp >= `timestamp_ms`: the last entry whose running maximum is
    // still below it, or the first entry. nullopt only if the index is empty.
    [[nodiscard]] std::optional<IndexEntry> scan_start_for_timestamp(
        std::int64_t timestamp_ms) const noexcept;

    [[nodiscard]] const std::vector<IndexEntry>& entries() const noexcept { return entries_; }
    [[nodiscard]] std::uint64_t base_offset() const noexcept { return base_offset_; }
    // Largest timestamp of any batch passed to on_batch (or loaded).
    [[nodiscard]] std::optional<std::int64_t> max_timestamp_ms() const noexcept {
        return max_timestamp_ms_;
    }

    // Serialises the index file for a segment of `segment_size` bytes.
    [[nodiscard]] Bytes encode(std::uint32_t segment_size) const;

    // An index that continues from `entries` (a recovery checkpoint's): the
    // last entry is dropped and its batch must be the next one passed to
    // on_batch(), which re-adds it, so scanning resumes at that batch. The
    // running maximum timestamp carries over. `entries` must be non-empty and
    // monotonic (decode_recovery_checkpoint checks it).
    [[nodiscard]] static OffsetIndex resume(std::uint64_t base_offset, std::uint32_t interval_bytes,
                                            std::span<const IndexEntry> entries);

    // Parses and validates an index file. Fails with corrupt_data (or
    // unsupported_format) if anything disagrees: checksums, base offset,
    // segment size, monotonicity, or entries outside the segment.
    [[nodiscard]] static Result<OffsetIndex> decode(ByteSpan data, std::uint64_t base_offset,
                                                    std::uint32_t segment_size,
                                                    std::uint32_t interval_bytes);

  private:
    std::uint64_t base_offset_;
    std::uint32_t interval_bytes_;
    std::vector<IndexEntry> entries_;
    std::uint64_t bytes_since_entry_ = 0;
    std::optional<std::int64_t> max_timestamp_ms_;
};

}  // namespace rivet::storage
