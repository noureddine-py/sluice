#pragma once

// One segment file of a partition log and its derived index
// (docs/contracts/storage-format.md, "Segment file").
//
// Ownership and threading: a Segment is shared (std::shared_ptr) because
// readers pin the segments they are reading while retention may concurrently
// remove the segment from its partition and unlink its files; the open file
// handle keeps the data readable until the last reader releases it.
// Mutating calls (append, sync, seal, write_index, remove_files) come from the
// partition's single writer. Reads may run on any thread concurrently with the
// writer. `mu_` guards the size, offsets, index and sealed flag; file I/O is
// never performed while holding it.

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"
#include "record/batch_format.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/segment_format.hpp"

namespace rivet::storage {

[[nodiscard]] std::string segment_file_name(std::uint64_t base_offset);
[[nodiscard]] std::string index_file_name(std::uint64_t base_offset);
// Parses "<20 decimal digits>.log"; nullopt for any other name.
[[nodiscard]] std::optional<std::uint64_t> parse_segment_file_name(std::string_view name);

struct SegmentOptions {
    std::uint32_t index_interval_bytes = kDefaultIndexIntervalBytes;
};

// What recovery did to a segment, for logs and metrics.
struct SegmentRecovery {
    std::uint64_t truncated_bytes = 0;
    std::string truncation_reason;  // empty unless truncated
    bool index_rebuilt = false;
    bool header_rewritten = false;  // creation of the active segment was interrupted
    // The active segment was recovered from a recovery checkpoint (ADR 0007),
    // and how many bytes recovery scanned.
    bool checkpoint_used = false;
    std::uint64_t scanned_bytes = 0;
    std::string index_error;  // why a stored index was rejected, if it was
    // Active segment only: every surviving batch that carried producer fields,
    // in offset order.
    std::vector<ProducerBatch> producer_batches{};
};

// Whole, checksum-verified batches copied out of a segment.
struct SegmentRead {
    Bytes data;
    std::uint64_t first_offset = 0;  // base offset of the first batch
    std::uint64_t next_offset = 0;   // one past the last record in `data`
    std::uint32_t batch_count = 0;
    std::uint64_t end_position = 0;  // segment position after the last batch
};

class Segment {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Creates an empty active segment and syncs its header. The caller must
    // sync the directory before relying on the file's existence.
    [[nodiscard]] static Result<std::shared_ptr<Segment>> create(io::FileSystem& fs,
                                                                 const std::filesystem::path& dir,
                                                                 std::uint64_t base_offset,
                                                                 std::int64_t created_ms,
                                                                 const SegmentOptions& options);

    // Opens an immutable segment: validates the header, loads the index or
    // rebuilds it, and verifies that the batches after the last index entry
    // chain exactly to the end of the file. Any inconsistency is corruption.
    [[nodiscard]] static Result<std::shared_ptr<Segment>> open_sealed(
        io::FileSystem& fs, const std::filesystem::path& dir, std::uint64_t base_offset,
        const SegmentOptions& options, SegmentRecovery& recovery);

    // Opens the last segment for appending. Applies the recovery policy of
    // docs/contracts/delivery.md section 8: a torn tail is truncated, damage
    // followed by any valid batch is corruption. With a `checkpoint` (decoded
    // for this segment), scanning starts at its last index entry instead of
    // the first batch; the durable prefix it records must be intact up to
    // its end, or the segment is corrupt (never truncated).
    [[nodiscard]] static Result<std::shared_ptr<Segment>> open_active(
        io::FileSystem& fs, const std::filesystem::path& dir, std::uint64_t base_offset,
        std::int64_t now_ms, const SegmentOptions& options, SegmentRecovery& recovery,
        const RecoveryCheckpoint* checkpoint = nullptr);

    Segment(Passkey, io::FileSystem& fs, std::filesystem::path dir, std::uint64_t base_offset,
            std::int64_t created_ms, std::unique_ptr<io::File> file, OffsetIndex index,
            std::uint64_t size, std::uint64_t next_offset,
            std::optional<std::int64_t> max_timestamp_ms, bool sealed,
            const SegmentOptions& options, bool follows_gap = false);

    Segment(const Segment&) = delete;
    Segment& operator=(const Segment&) = delete;
    ~Segment() = default;

    [[nodiscard]] std::uint64_t base_offset() const noexcept { return base_offset_; }
    [[nodiscard]] std::int64_t created_ms() const noexcept { return created_ms_; }
    // The header declares that offsets before base_offset() and after the end
    // of the previous segment were removed by a repair (ADR 0006).
    [[nodiscard]] bool follows_gap() const noexcept { return follows_gap_; }
    [[nodiscard]] std::uint64_t next_offset() const;
    [[nodiscard]] std::uint64_t size_bytes() const;
    [[nodiscard]] std::optional<std::int64_t> max_timestamp_ms() const;
    [[nodiscard]] bool sealed() const;
    [[nodiscard]] std::filesystem::path log_path() const;
    [[nodiscard]] std::filesystem::path index_path() const;

    // Appends one validated batch whose base offset equals next_offset().
    // Does not sync. If the write fails the file is truncated back to its
    // previous size and the write error is returned; if that truncation also
    // fails the error is storage_failure and the segment must not be used.
    [[nodiscard]] Status append(ByteSpan batch, const record::BatchHeader& header);

    // fdatasync. Failure is reported as storage_failure and is permanent.
    [[nodiscard]] Status sync();

    // Syncs and marks the segment immutable.
    [[nodiscard]] Status seal();

    // Writes the index file atomically. The index is derived data, so failure
    // is reportable but does not affect correctness.
    [[nodiscard]] Status write_index() const;

    // Reads whole batches starting with the one that contains `offset`, until
    // adding another batch would exceed `max_bytes` (the first batch is always
    // returned) or `end_position` is reached. Every batch's checksum is
    // verified; a mismatch is corrupt_data. `offset` must lie in
    // [base_offset, next offset at end_position).
    [[nodiscard]] Result<SegmentRead> read(std::uint64_t offset, std::uint32_t max_bytes,
                                           std::uint64_t end_position) const;

    // Reads exactly out.size() bytes at `position`, which the caller has
    // checked lie below size_bytes(). For copying pinned data (online
    // backup); reads never block appends.
    [[nodiscard]] Status read_raw(std::uint64_t position, MutableByteSpan out) const;

    // The index file this segment would write now (storage-format.md, "Index
    // file"). Meaningful for sealed segments, whose index is complete.
    [[nodiscard]] Bytes encode_index() const;
    // A copy of the in-memory index entries (for recovery checkpoints).
    [[nodiscard]] std::vector<IndexEntry> index_entries() const;

    // Offset of the first record below `end_position` whose timestamp is
    // >= `timestamp_ms`, or nullopt if there is none. Record timestamps need
    // not be monotonic; "first" is in offset order.
    [[nodiscard]] Result<std::optional<std::uint64_t>> offset_for_timestamp(
        std::int64_t timestamp_ms, std::uint64_t end_position) const;

    // Removal is two steps so that the in-memory log can be updated between
    // them. mark_deleted() renames the log to "<name>.deleted": the commit
    // point, because once the rename has happened a restart will not load the
    // segment (startup removes .deleted files). finish_removal() syncs the
    // directory and unlinks the files; if it fails, startup completes the job.
    // Readers holding this object keep reading through the open descriptor.
    [[nodiscard]] Status mark_deleted();
    [[nodiscard]] Status finish_removal();
    // Both steps.
    [[nodiscard]] Status remove_files();

  private:
    struct Located {
        std::uint64_t position = 0;
        record::BatchHeader header{};
    };
    // Walks batch headers from `position` to the batch containing `offset`.
    [[nodiscard]] Result<Located> locate(std::uint64_t offset, std::uint64_t position,
                                         std::uint64_t limit) const;
    // As locate(), starting from the index; if the index leads somewhere that
    // is not a batch boundary, rebuilds it and walks from the first batch.
    [[nodiscard]] Result<Located> locate_via_index(std::uint64_t offset, std::uint64_t limit) const;
    [[nodiscard]] Status rebuild_index() const;

    io::FileSystem* fs_;
    std::filesystem::path dir_;
    const std::uint64_t base_offset_;
    const std::int64_t created_ms_;
    const bool follows_gap_;
    std::unique_ptr<io::File> file_;
    SegmentOptions options_;

    mutable std::mutex mu_;
    mutable OffsetIndex index_;  // replaced by rebuild_index() if found wrong
    std::uint64_t size_;
    std::uint64_t next_offset_;
    std::optional<std::int64_t> max_timestamp_ms_;
    bool sealed_;
};

}  // namespace rivet::storage
