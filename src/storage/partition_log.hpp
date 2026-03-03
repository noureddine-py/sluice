#pragma once

// The log of one partition: an ordered list of segments, the last of which is
// active (docs/contracts/delivery.md sections 3-4, 8, 10, 11, 13).
//
// Threading: one writer at a time calls append, sync, roll_if_due and
// apply_retention (the server serialises them on the partition's executor).
// read, offset_for_timestamp, offsets, state and size_bytes may be called from
// any thread concurrently with the writer. `mu_` guards the segment list and
// the visibility state; no file I/O happens while it is held, except that
// creating a PartitionLog performs recovery before the object is shared.
//
// Visibility: records are readable only below the high watermark (HWM).
// With Durability::fsync the HWM advances only after a successful sync covers
// the records; with Durability::os_buffered it advances as soon as the write
// returns. A failed write that cannot be undone, a failed sync, a failed roll,
// or corruption found by recovery or a read moves the partition to the
// sticky `failed` state, after which every operation returns
// partition_unavailable until the process restarts and recovery runs again.

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "io/file_system.hpp"
#include "record/batch_format.hpp"
#include "storage/segment.hpp"

namespace rivet::storage {

enum class Durability : std::uint8_t {
    fsync,        // acknowledge and expose after fdatasync
    os_buffered,  // acknowledge and expose after write(2); see the contract's loss window
};

struct PartitionConfig {
    std::uint64_t segment_bytes = 64ULL << 20U;
    std::int64_t segment_ms = 7LL * 24 * 3600 * 1000;
    std::uint32_t index_interval_bytes = kDefaultIndexIntervalBytes;
    Durability durability = Durability::fsync;

    static constexpr std::uint64_t kMinSegmentBytes = 1024;

    [[nodiscard]] Status validate() const;
};

struct RetentionPolicy {
    // Remove sealed segments whose newest record is older than this.
    std::optional<std::int64_t> retention_ms{};
    // Remove the oldest sealed segments while the partition would stay at or
    // above this many bytes without them.
    std::optional<std::uint64_t> retention_bytes{};
    // Remove sealed segments whose records all lie below this offset. Used to
    // discard metadata-log segments already covered by a snapshot.
    std::optional<std::uint64_t> remove_before_offset{};
};

struct PartitionOffsets {
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
    std::uint64_t log_end_offset = 0;

    friend bool operator==(const PartitionOffsets&, const PartitionOffsets&) = default;
};

enum class PartitionState : std::uint8_t { healthy, failed };

struct PartitionRecovery {
    std::size_t segments = 0;
    std::size_t indexes_rebuilt = 0;
    std::size_t files_removed = 0;
    std::uint64_t truncated_bytes = 0;
    // Discontinuities between segments declared by a repair (ADR 0006), and
    // the number of offsets they skip in total.
    std::size_t gaps = 0;
    std::uint64_t gap_offsets = 0;
    // The active segment was recovered from its recovery checkpoint (ADR
    // 0007); bytes of it that recovery scanned either way.
    bool checkpoint_used = false;
    std::uint64_t active_scanned_bytes = 0;
    bool created = false;  // the partition had no segments and was initialised
    std::vector<std::string> notes;
    // Producer fields of the batches in the active segment, for rebuilding
    // deduplication state. Producers whose last batch is in a sealed segment
    // are not recovered (delivery.md section 7).
    std::vector<ProducerBatch> producer_batches{};
};

// A segment held for copying: `length` bytes of it are part of the pinned
// view (all of a sealed segment, the visible prefix of the active one).
struct PinnedSegment {
    std::shared_ptr<const Segment> segment{};
    std::uint64_t length = 0;
    bool sealed = false;
};

// Every visible record of a partition at one instant, held so that neither
// retention nor topic deletion can take the bytes away while they are
// copied: a removed segment stays readable through its open descriptor.
struct PinnedLog {
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
    std::vector<PinnedSegment> segments{};
};

// The prefix of the active segment known to be durable: synced by the last
// successful sync, by sealing the previous segment, or by recovery.
struct DurableExtent {
    std::uint64_t segment_base = 0;
    std::uint64_t position = kSegmentHeaderSize;  // bytes [0, position) are durable
    std::uint64_t next_offset = 0;                // the offset after them

    friend bool operator==(const DurableExtent&, const DurableExtent&) = default;
};

struct AppendResult {
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;
    // True if the records are already visible (os_buffered); fsync-mode
    // records become visible at the next successful sync().
    bool visible = false;
};

struct FetchResult {
    Bytes data;  // whole, checksum-verified batches; empty at the HWM
    std::uint64_t next_offset = 0;
    PartitionOffsets offsets;
};

struct RetentionResult {
    std::size_t segments_removed = 0;
    std::uint64_t bytes_removed = 0;
    std::uint64_t log_start_offset = 0;
    std::vector<std::string> errors;  // files that could not be removed
};

class PartitionLog {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Recovers the partition in `dir` (which must exist). Recovery problems -
    // corruption, unsupported formats, I/O errors - do not fail open(): they
    // produce a log in the failed state so that the rest of the server can
    // still run and report it. Only invalid configuration is an error.
    [[nodiscard]] static Result<std::unique_ptr<PartitionLog>> open(io::FileSystem& fs,
                                                                    std::filesystem::path dir,
                                                                    const PartitionConfig& config,
                                                                    const Clock& clock,
                                                                    PartitionRecovery& recovery);

    PartitionLog(Passkey, io::FileSystem& fs, std::filesystem::path dir,
                 const PartitionConfig& config, const Clock& clock);
    PartitionLog(const PartitionLog&) = delete;
    PartitionLog& operator=(const PartitionLog&) = delete;
    ~PartitionLog() = default;

    // ---- writer ----

    // Appends a batch that has passed record::validate_batch. Assigns its
    // offsets (rewriting `batch` in place) and rolls the active segment first
    // if needed. Does not sync. Errors: partition_unavailable if failed;
    // no_space/io_error if the write failed cleanly (partition stays healthy);
    // storage_failure if the partition had to be failed.
    [[nodiscard]] Result<AppendResult> append(MutableByteSpan batch,
                                              const record::BatchHeader& header);

    // Makes every appended record durable; in fsync mode also visible.
    // Failure fails the partition and returns storage_failure.
    [[nodiscard]] Status sync();

    // True if records have been appended since the last successful sync.
    [[nodiscard]] bool has_unsynced_data() const;

    // Rolls the active segment if its first batch was appended more than
    // segment_ms ago.
    [[nodiscard]] Status roll_if_due();

    // Removes whole sealed segments from the front according to `policy`,
    // evaluated against the clock's wall time. Never touches the active
    // segment. Readers that already pinned a removed segment finish normally.
    [[nodiscard]] Result<RetentionResult> apply_retention(const RetentionPolicy& policy);

    // ---- readers (any thread) ----

    // Batches starting with the one containing `offset`, limited by
    // `max_bytes` (at least one batch is returned when any is available).
    // offset_out_of_range if `offset` is below the log start or above the HWM;
    // empty data if it equals the HWM. An offset inside a repair gap
    // (ADR 0006) reads from the first offset after the gap; if the gap ends
    // at the HWM the data is empty and next_offset is the HWM.
    [[nodiscard]] Result<FetchResult> read(std::uint64_t offset, std::uint32_t max_bytes) const;

    // ---- recovery checkpoints (writer only) ----

    [[nodiscard]] DurableExtent durable_extent() const;

    // Writes the active segment's recovery checkpoint (ADR 0007) covering
    // its durable extent, with the producer batches among `producers` that
    // lie inside it. Atomic; a failure is reportable but harmless, since
    // without a checkpoint recovery scans the segment in full.
    [[nodiscard]] Status write_checkpoint(std::span<const ProducerBatch> producers);

    // Pins the segments holding [log start, high watermark) as they are now
    // (online backup). Bytes past the high watermark are never included, so
    // in fsync mode everything pinned is durable. partition_unavailable if
    // the partition has failed.
    [[nodiscard]] Result<PinnedLog> pin_visible() const;

    // First visible offset whose record timestamp is >= `timestamp_ms`, or
    // nullopt if every visible record is older.
    [[nodiscard]] Result<std::optional<std::uint64_t>> offset_for_timestamp(
        std::int64_t timestamp_ms) const;

    [[nodiscard]] PartitionOffsets offsets() const;
    [[nodiscard]] PartitionState state() const;
    [[nodiscard]] std::string failure_reason() const;
    [[nodiscard]] std::uint64_t size_bytes() const;
    [[nodiscard]] std::size_t segment_count() const;
    [[nodiscard]] const std::filesystem::path& directory() const noexcept { return dir_; }
    [[nodiscard]] Durability durability() const noexcept { return config_.durability; }

    // Moves the partition to the failed state (idempotent; the first reason
    // is kept). Used by readers that detect corruption.
    void fail(std::string reason) const;

  private:
    [[nodiscard]] Status recover(PartitionRecovery& recovery);
    // Accepts `next` after `previous` if its base offset is the end of
    // `previous`, or greater and declared as a repair gap.
    [[nodiscard]] static Status check_continuity(const Segment& previous, const Segment& next,
                                                 PartitionRecovery& recovery);
    [[nodiscard]] Status roll(std::int64_t now_ms);
    // The checkpoint for `active_base`, if a valid one exists. Removes
    // checkpoints of other segments and any that fail their checks.
    [[nodiscard]] Result<std::optional<RecoveryCheckpoint>> load_checkpoint(
        const std::vector<std::string>& names, std::uint64_t active_base,
        PartitionRecovery& recovery);
    [[nodiscard]] Status check_healthy() const;
    [[nodiscard]] std::shared_ptr<Segment> active() const;

    io::FileSystem* fs_;
    const std::filesystem::path dir_;
    const PartitionConfig config_;
    const Clock* clock_;

    // Writer-only state.
    bool unsynced_ = false;
    // When the active segment received its first batch; segment_ms is measured
    // from here so that an idle, empty segment is not rolled the moment it is
    // first written. nullopt while the active segment is empty.
    std::optional<std::int64_t> active_first_append_ms_;

    mutable std::mutex mu_;
    std::vector<std::shared_ptr<Segment>> segments_;  // ascending base offset; last is active
    std::uint64_t log_start_offset_ = 0;
    std::uint64_t high_watermark_ = 0;
    std::uint64_t log_end_offset_ = 0;
    // Readable byte limit within the active segment, matching the HWM.
    std::uint64_t active_visible_position_ = kSegmentHeaderSize;
    DurableExtent durable_{};
    mutable PartitionState state_ = PartitionState::healthy;
    mutable std::string failure_reason_;
};

}  // namespace rivet::storage
