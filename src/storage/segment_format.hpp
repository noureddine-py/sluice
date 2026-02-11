#pragma once

// The on-disk encoding of segment files shared by the segment implementation
// and offline repair (docs/contracts/storage-format.md, "Segment file"): the
// segment header codec and the sequential batch scanner that recovery,
// index rebuilds and repair planning use to walk a segment.
//
// Nothing here keeps state between calls or writes to a file.

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "io/file_system.hpp"
#include "record/batch_format.hpp"
#include "storage/offset_index.hpp"

namespace rivet::storage {

inline constexpr std::uint32_t kSegmentMagic = 0x47535652;  // "RVSG"
inline constexpr std::uint16_t kSegmentFormatVersion = 1;
inline constexpr std::size_t kSegmentHeaderSize = 32;
inline constexpr std::uint64_t kMaxSegmentBytes = 1ULL << 30U;

// Recovery and repair accept any batch the format allows; the configured limit
// may have been lowered since the batch was written.
inline constexpr std::uint32_t kScanBatchLimit = record::BatchLimits::kMaxBatchBytesCap;

// The producer fields of one batch, as needed to rebuild deduplication state
// (delivery.md section 7) after a restart.
struct ProducerBatch {
    record::ProducerInfo producer;
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;

    friend bool operator==(const ProducerBatch&, const ProducerBatch&) = default;
};

// Segment header flags (storage-format.md, "Segment file").
//
// follows_gap: the segment's base offset is greater than the end of the
// segment before it; the offsets in between were removed by an explicit
// repair (ADR 0006). Recovery accepts a discontinuity between two segments
// only when the later one carries this flag.
inline constexpr std::uint16_t kSegmentFlagFollowsGap = 0x0001;
inline constexpr std::uint16_t kKnownSegmentFlags = kSegmentFlagFollowsGap;

struct SegmentHeader {
    std::uint64_t base_offset = 0;
    std::int64_t created_ms = 0;
    std::uint16_t flags = 0;

    [[nodiscard]] bool follows_gap() const noexcept {
        return (flags & kSegmentFlagFollowsGap) != 0;
    }

    friend bool operator==(const SegmentHeader&, const SegmentHeader&) = default;
};

[[nodiscard]] Bytes encode_segment_header(const SegmentHeader& header);

// Decodes and validates the 32-byte header. A wrong magic, checksum or
// reserved field is corrupt_data; another format version, or a flag this
// build does not know in a header whose checksum matches, is
// unsupported_format. `path` names the file in messages.
[[nodiscard]] Result<SegmentHeader> decode_segment_header(ByteSpan data,
                                                          const std::filesystem::path& path);

// Reads and decodes the header of `file` and checks that its base offset is
// the one in the file name.
[[nodiscard]] Result<SegmentHeader> read_segment_header(const io::File& file,
                                                        std::uint64_t base_offset);

// Sequential reader over a file with a refillable window, so scans issue one
// large read per chunk instead of one small read per batch header.
class ChunkReader {
  public:
    static constexpr std::size_t kChunkBytes = 1U << 20U;

    ChunkReader(const io::File& file, std::uint64_t file_size) : file_(file), size_(file_size) {}

    // Returns a view of [position, position + length), or nullopt if that range
    // extends past the end of the file. The view is invalidated by the next
    // call.
    [[nodiscard]] Result<std::optional<ByteSpan>> view(std::uint64_t position, std::size_t length);

  private:
    const io::File& file_;
    std::uint64_t size_;
    std::uint64_t start_ = 0;
    Bytes buffer_;
};

struct ScanOutcome {
    std::uint64_t end_position = 0;  // after the last valid batch
    std::uint64_t next_offset = 0;
    std::optional<std::int64_t> max_timestamp_ms{};
    std::optional<std::int64_t> first_timestamp_ms{};  // of the first valid batch
    std::uint64_t batches = 0;
    std::string invalid_reason{};  // non-empty if the scan stopped before EOF
};

// Walks batches from `position`, expecting contiguous offsets from
// `next_offset`, until EOF or the first batch that is not valid. I/O errors are
// returned as errors; invalid data ends the scan and is described in the
// outcome. Valid batches are added to `index` and their producer fields to
// `producers` when those are non-null.
[[nodiscard]] Result<ScanOutcome> scan_batches(const io::File& file, std::uint64_t file_size,
                                               std::uint64_t position, std::uint64_t next_offset,
                                               OffsetIndex* index,
                                               std::vector<ProducerBatch>* producers = nullptr);

// A checksum-valid batch found by a resynchronising search.
struct FoundBatch {
    std::uint64_t position = 0;
    record::BatchHeader header{};
};

// Searches for a checksum-valid batch starting strictly after `from` (and not
// before `min_position`) whose base offset is at least `min_base_offset`.
// Batches with smaller base offsets are skipped as if they were damage.
// Finding one means the damage at `from` is followed by real data, i.e.
// mid-log corruption rather than a torn tail.
[[nodiscard]] Result<std::optional<FoundBatch>> find_batch_after(const io::File& file,
                                                                 std::uint64_t file_size,
                                                                 std::uint64_t from,
                                                                 std::uint64_t min_base_offset = 0,
                                                                 std::uint64_t min_position = 0);

}  // namespace rivet::storage
