#include "storage/partition_log.hpp"

#include <algorithm>
#include <format>
#include <limits>

#include "base/assert.hpp"
#include "base/checked.hpp"
#include "base/try.hpp"
#include "storage/repair.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;

constexpr std::string_view kDeletedSuffix = ".deleted";
constexpr std::string_view kTmpSuffix = ".tmp";
constexpr std::string_view kIndexSuffix = ".idx";

Error unavailable(std::string_view reason) {
    return make_error(ErrorCode::partition_unavailable, "partition failed: {}", reason);
}

}  // namespace

Status PartitionConfig::validate() const {
    if (segment_bytes < kMinSegmentBytes || segment_bytes > kMaxSegmentBytes) {
        return make_error(ErrorCode::invalid_argument, "segment_bytes must be in [{}, {}], got {}",
                          kMinSegmentBytes, kMaxSegmentBytes, segment_bytes);
    }
    if (segment_ms <= 0) {
        return make_error(ErrorCode::invalid_argument, "segment_ms must be positive, got {}",
                          segment_ms);
    }
    if (index_interval_bytes == 0) {
        return make_error(ErrorCode::invalid_argument, "index_interval_bytes must be positive");
    }
    return {};
}

PartitionLog::PartitionLog(Passkey, io::FileSystem& fs, fs::path dir, const PartitionConfig& config,
                           const Clock& clock)
    : fs_(&fs), dir_(std::move(dir)), config_(config), clock_(&clock) {}

Result<std::unique_ptr<PartitionLog>> PartitionLog::open(io::FileSystem& fs, fs::path dir,
                                                         const PartitionConfig& config,
                                                         const Clock& clock,
                                                         PartitionRecovery& recovery) {
    RIVET_TRY(config.validate());
    auto log = std::make_unique<PartitionLog>(Passkey{}, fs, std::move(dir), config, clock);
    if (Status recovered = log->recover(recovery); !recovered.ok()) {
        log->fail(recovered.error().to_string());
        log->segments_.clear();
        recovery.notes.push_back("recovery failed: " + recovered.error().to_string());
    }
    return log;
}

Status PartitionLog::recover(PartitionRecovery& recovery) {
    RIVET_ASSIGN_OR_RETURN(const std::vector<std::string> names, fs_->list_directory(dir_));
    if (std::find(names.begin(), names.end(), kRepairIntentName) != names.end()) {
        // A half-repaired partition is never served (ADR 0006). Nothing is
        // touched: the recorded steps expect the directory as they left it.
        return make_error(ErrorCode::unavailable,
                          "an interrupted repair is pending ({}); finish it with rivet-admin "
                          "repair --apply",
                          (dir_ / kRepairIntentName).string());
    }

    std::vector<std::uint64_t> bases;
    std::vector<std::string> indexes;
    for (const std::string& name : names) {
        if (name.ends_with(kDeletedSuffix) || name.ends_with(kTmpSuffix)) {
            // Remnant of an interrupted segment removal or atomic index write.
            RIVET_TRY(fs_->remove_file(dir_ / name));
            ++recovery.files_removed;
            recovery.notes.push_back("removed leftover file " + name);
        } else if (const auto base = parse_segment_file_name(name)) {
            bases.push_back(*base);
        } else if (parse_checkpoint_file_name(name)) {
            // Handled once the active segment is known.
        } else if (name.ends_with(kIndexSuffix)) {
            indexes.push_back(name);
        } else {
            recovery.notes.push_back("ignored unexpected file " + name);
        }
    }
    std::sort(bases.begin(), bases.end());
    for (const std::string& idx : indexes) {
        const bool has_segment = std::any_of(
            bases.begin(), bases.end(), [&](std::uint64_t b) { return index_file_name(b) == idx; });
        if (!has_segment) {
            RIVET_TRY(fs_->remove_file(dir_ / idx));
            ++recovery.files_removed;
            recovery.notes.push_back("removed orphan index " + idx);
        }
    }
    if (recovery.files_removed > 0) {
        RIVET_TRY(fs_->sync_directory(dir_));
    }

    const SegmentOptions options{.index_interval_bytes = config_.index_interval_bytes};
    if (bases.empty()) {
        RIVET_ASSIGN_OR_RETURN(auto first,
                               Segment::create(*fs_, dir_, 0, clock_->wall_time_ms(), options));
        RIVET_TRY(fs_->sync_directory(dir_));
        durable_ =
            DurableExtent{.segment_base = 0, .position = kSegmentHeaderSize, .next_offset = 0};
        segments_.push_back(std::move(first));
        recovery.created = true;
    } else {
        for (std::size_t i = 0; i + 1 < bases.size(); ++i) {
            SegmentRecovery seg_rec;
            RIVET_ASSIGN_OR_RETURN(auto seg,
                                   Segment::open_sealed(*fs_, dir_, bases[i], options, seg_rec));
            if (!segments_.empty()) {
                RIVET_TRY(check_continuity(*segments_.back(), *seg, recovery));
            }
            if (seg_rec.index_rebuilt) {
                ++recovery.indexes_rebuilt;
                recovery.notes.push_back(
                    std::format("rebuilt index for segment {}{}", bases[i],
                                seg_rec.index_error.empty() ? "" : ": " + seg_rec.index_error));
            }
            segments_.push_back(std::move(seg));
        }
        RIVET_ASSIGN_OR_RETURN(const std::optional<RecoveryCheckpoint> checkpoint,
                               load_checkpoint(names, bases.back(), recovery));
        SegmentRecovery active_rec;
        RIVET_ASSIGN_OR_RETURN(
            auto active,
            Segment::open_active(*fs_, dir_, bases.back(), clock_->wall_time_ms(), options,
                                 active_rec, checkpoint ? &*checkpoint : nullptr));
        recovery.producer_batches = std::move(active_rec.producer_batches);
        recovery.checkpoint_used = active_rec.checkpoint_used;
        recovery.active_scanned_bytes = active_rec.scanned_bytes;
        if (!segments_.empty()) {
            RIVET_TRY(check_continuity(*segments_.back(), *active, recovery));
        }
        // After a process crash the tail of the active segment may have been
        // written but never synced. In fsync mode nothing may be visible
        // before it is durable (delivery.md section 4), so make the recovered
        // tail durable before exposing it.
        if (config_.durability == Durability::fsync) {
            RIVET_TRY(active->sync());
            durable_ = DurableExtent{.segment_base = active->base_offset(),
                                     .position = active->size_bytes(),
                                     .next_offset = active->next_offset()};
        } else if (checkpoint && active_rec.checkpoint_used) {
            // os_buffered: only what the checkpoint recorded is known durable
            // until the next sync.
            durable_ = DurableExtent{.segment_base = active->base_offset(),
                                     .position = checkpoint->durable_size,
                                     .next_offset = checkpoint->next_offset};
        } else {
            durable_ = DurableExtent{.segment_base = active->base_offset(),
                                     .position = kSegmentHeaderSize,
                                     .next_offset = active->base_offset()};
        }
        // os_buffered: the recovered tail beyond the known-durable prefix was
        // written by the previous process but may never have been synced. It
        // is already visible, so it must be synced within
        // os_buffered_sync_interval like any other write (delivery.md
        // section 4), and only a sync lets the durable extent, and with it
        // the recovery checkpoint, cover it. Without this a repeated crash
        // rescans an ever longer tail.
        unsynced_ = active->size_bytes() > durable_.position;
        if (active_rec.truncated_bytes > 0) {
            recovery.truncated_bytes += active_rec.truncated_bytes;
            recovery.notes.push_back(std::format("truncated {} bytes from active segment {}: {}",
                                                 active_rec.truncated_bytes, bases.back(),
                                                 active_rec.header_rewritten
                                                     ? "interrupted segment creation"
                                                     : active_rec.truncation_reason));
        }
        segments_.push_back(std::move(active));
    }

    recovery.segments = segments_.size();
    log_start_offset_ = segments_.front()->base_offset();
    log_end_offset_ = segments_.back()->next_offset();
    // Whatever survived recovery is on disk and was verified, so all of it is
    // visible. For os_buffered topics this may include records that were never
    // synced; they are visible to this process exactly as before the restart.
    high_watermark_ = log_end_offset_;
    active_visible_position_ = segments_.back()->size_bytes();
    if (segments_.back()->next_offset() > segments_.back()->base_offset()) {
        active_first_append_ms_ = segments_.back()->created_ms();
    }
    return {};
}

Status PartitionLog::check_continuity(const Segment& previous, const Segment& next,
                                      PartitionRecovery& recovery) {
    const std::uint64_t end = previous.next_offset();
    const std::uint64_t base = next.base_offset();
    if (base == end) {
        return {};
    }
    if (base > end && next.follows_gap()) {
        ++recovery.gaps;
        recovery.gap_offsets += base - end;
        recovery.notes.push_back(std::format(
            "segment {} follows a repair gap: offsets [{}, {}) were removed", base, end, base));
        return {};
    }
    return make_error(ErrorCode::corrupt_data,
                      "segment {} ends at offset {} but the next segment starts at {}{}",
                      previous.base_offset(), end, base,
                      base > end ? " (a segment file is missing?)" : " (segments overlap)");
}

std::shared_ptr<Segment> PartitionLog::active() const {
    const std::scoped_lock lock(mu_);
    RIVET_ASSERT(!segments_.empty(), "healthy partition has an active segment");
    return segments_.back();
}

Status PartitionLog::check_healthy() const {
    const std::scoped_lock lock(mu_);
    if (state_ == PartitionState::failed) {
        return unavailable(failure_reason_);
    }
    return {};
}

void PartitionLog::fail(std::string reason) const {
    const std::scoped_lock lock(mu_);
    if (state_ != PartitionState::failed) {
        state_ = PartitionState::failed;
        failure_reason_ = std::move(reason);
    }
}

Status PartitionLog::roll(std::int64_t now_ms) {
    const std::shared_ptr<Segment> old = active();
    // Seal first: once the new segment exists, the old one must already be
    // durable, so recovery can treat every non-final segment as complete.
    if (Status sealed = old->seal(); !sealed.ok()) {
        fail("sealing segment failed: " + sealed.error().message());
        return Error(ErrorCode::storage_failure, sealed.error().message());
    }
    // The index is derived; failing to write it only slows the next startup.
    (void)old->write_index();

    const SegmentOptions options{.index_interval_bytes = config_.index_interval_bytes};
    auto created = Segment::create(*fs_, dir_, old->next_offset(), now_ms, options);
    if (!created.ok()) {
        fail("creating segment failed after sealing: " + created.error().message());
        return Error(ErrorCode::storage_failure, created.error().message());
    }
    if (Status synced = fs_->sync_directory(dir_); !synced.ok()) {
        fail("syncing partition directory failed: " + synced.error().message());
        return Error(ErrorCode::storage_failure, synced.error().message());
    }

    active_first_append_ms_.reset();
    // The sealed segment no longer needs its checkpoint; startup would remove
    // it anyway.
    if (const fs::path stale = dir_ / checkpoint_file_name(old->base_offset());
        fs_->exists(stale).value_or(false)) {
        (void)fs_->remove_file(stale);
    }
    const std::scoped_lock lock(mu_);
    durable_ = DurableExtent{.segment_base = created.value()->base_offset(),
                             .position = kSegmentHeaderSize,
                             .next_offset = created.value()->base_offset()};
    segments_.push_back(std::move(created).value());
    if (config_.durability == Durability::fsync) {
        // Sealing synced every record of the old segment.
        high_watermark_ = old->next_offset();
    }
    active_visible_position_ = kSegmentHeaderSize;
    return {};
}

Result<AppendResult> PartitionLog::append(MutableByteSpan batch,
                                          const record::BatchHeader& header) {
    RIVET_TRY(check_healthy());
    RIVET_ASSERT(header.batch_length == batch.size(), "header describes the batch");

    std::shared_ptr<Segment> seg = active();
    const std::uint64_t base = seg->next_offset();
    const auto next = checked_add<std::uint64_t>(base, header.record_count);
    if (!next || *next > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        return make_error(ErrorCode::resource_exhausted, "partition offset space exhausted");
    }

    const std::int64_t now_ms = clock_->wall_time_ms();
    const bool has_data = seg->next_offset() > seg->base_offset();
    const bool size_due = seg->size_bytes() + batch.size() > config_.segment_bytes;
    const bool offsets_due = *next - seg->base_offset() > 0xFFFFFFFFULL;
    const bool age_due =
        active_first_append_ms_ && now_ms - *active_first_append_ms_ >= config_.segment_ms;
    if (has_data && (size_due || offsets_due || age_due)) {
        RIVET_TRY(roll(now_ms));
        seg = active();
    }

    record::assign_base_offset(batch, base);
    record::BatchHeader stamped = header;
    stamped.base_offset = base;

    if (Status written = seg->append(batch, stamped); !written.ok()) {
        if (written.code() == ErrorCode::storage_failure) {
            fail(written.error().message());
        }
        return std::move(written).error();
    }
    unsynced_ = true;
    if (!active_first_append_ms_) {
        active_first_append_ms_ = now_ms;
    }

    const std::scoped_lock lock(mu_);
    log_end_offset_ = *next;
    if (config_.durability == Durability::os_buffered) {
        high_watermark_ = *next;
        active_visible_position_ = seg->size_bytes();
    }
    return AppendResult{.base_offset = base,
                        .record_count = header.record_count,
                        .visible = config_.durability == Durability::os_buffered};
}

Status PartitionLog::sync() {
    RIVET_TRY(check_healthy());
    if (!unsynced_) {
        return {};
    }
    const std::shared_ptr<Segment> seg = active();
    // Capture what this sync covers before syncing: the writer is the only
    // appender and is the caller, so nothing is appended concurrently.
    const std::uint64_t covered_offset = seg->next_offset();
    const std::uint64_t covered_position = seg->size_bytes();
    if (Status synced = seg->sync(); !synced.ok()) {
        fail("fdatasync failed: " + synced.error().message());
        return synced;
    }
    unsynced_ = false;
    const std::scoped_lock lock(mu_);
    if (config_.durability == Durability::fsync) {
        high_watermark_ = covered_offset;
        active_visible_position_ = covered_position;
    }
    durable_ = DurableExtent{.segment_base = seg->base_offset(),
                             .position = covered_position,
                             .next_offset = covered_offset};
    return {};
}

DurableExtent PartitionLog::durable_extent() const {
    const std::scoped_lock lock(mu_);
    return durable_;
}

Status PartitionLog::write_checkpoint(std::span<const ProducerBatch> producers) {
    RIVET_TRY(check_healthy());
    const std::shared_ptr<Segment> seg = active();
    const DurableExtent extent = durable_extent();
    RIVET_ASSERT(extent.segment_base == seg->base_offset(),
                 "durable extent is of the active segment");
    RecoveryCheckpoint checkpoint{.base_offset = extent.segment_base,
                                  .durable_size = extent.position,
                                  .next_offset = extent.next_offset};
    for (const IndexEntry& e : seg->index_entries()) {
        if (e.position < extent.position) {
            checkpoint.index.push_back(e);
        }
    }
    for (const ProducerBatch& p : producers) {
        if (p.base_offset >= extent.segment_base && p.base_offset < extent.next_offset
            && extent.next_offset - p.base_offset >= p.record_count) {
            checkpoint.producers.push_back(p);
        }
    }
    std::sort(checkpoint.producers.begin(), checkpoint.producers.end(),
              [](const ProducerBatch& a, const ProducerBatch& b) {
                  return a.base_offset < b.base_offset;
              });
    return io::write_file_atomically(*fs_, dir_ / checkpoint_file_name(extent.segment_base),
                                     encode_recovery_checkpoint(checkpoint));
}

Result<std::optional<RecoveryCheckpoint>> PartitionLog::load_checkpoint(
    const std::vector<std::string>& names, std::uint64_t active_base, PartitionRecovery& recovery) {
    std::optional<RecoveryCheckpoint> found;
    bool removed = false;
    for (const std::string& name : names) {
        const auto base = parse_checkpoint_file_name(name);
        if (!base) {
            continue;
        }
        const fs::path path = dir_ / name;
        if (*base == active_base) {
            Result<Bytes> bytes = io::read_file(*fs_, path, kMaxCheckpointBytes);
            Result<RecoveryCheckpoint> decoded =
                bytes.ok() ? decode_recovery_checkpoint(*bytes, active_base)
                           : Result<RecoveryCheckpoint>(std::move(bytes).error());
            if (decoded.ok()) {
                found = std::move(decoded).value();
                continue;
            }
            if (decoded.code() == ErrorCode::io_error) {
                return std::move(decoded).error();
            }
            recovery.notes.push_back(
                std::format("ignored recovery checkpoint {}: {}", name, decoded.error().message()));
        } else {
            recovery.notes.push_back("removed stale recovery checkpoint " + name);
        }
        RIVET_TRY(fs_->remove_file(path));
        ++recovery.files_removed;
        removed = true;
    }
    if (removed) {
        RIVET_TRY(fs_->sync_directory(dir_));
    }
    return found;
}

bool PartitionLog::has_unsynced_data() const {
    return unsynced_;
}

Status PartitionLog::roll_if_due() {
    RIVET_TRY(check_healthy());
    const std::int64_t now_ms = clock_->wall_time_ms();
    if (active_first_append_ms_ && now_ms - *active_first_append_ms_ >= config_.segment_ms) {
        return roll(now_ms);
    }
    return {};
}

Result<RetentionResult> PartitionLog::apply_retention(const RetentionPolicy& policy) {
    RIVET_TRY(check_healthy());
    RetentionResult result;
    const std::int64_t now_ms = clock_->wall_time_ms();

    // Choose the victims without changing anything: oldest sealed segments
    // first, stopping at the first one that must be kept so the log stays a
    // contiguous suffix.
    std::vector<std::shared_ptr<Segment>> candidates;
    {
        const std::scoped_lock lock(mu_);
        std::uint64_t total = 0;
        for (const auto& seg : segments_) {
            total += seg->size_bytes();
        }
        for (std::size_t i = 0; i + 1 < segments_.size(); ++i) {
            const std::shared_ptr<Segment>& oldest = segments_[i];
            const auto newest_record = oldest->max_timestamp_ms();
            const bool expired = policy.retention_ms && newest_record
                                 && *newest_record < now_ms - *policy.retention_ms;
            const bool oversized =
                policy.retention_bytes && total - oldest->size_bytes() >= *policy.retention_bytes;
            const bool superseded = policy.remove_before_offset
                                    && oldest->next_offset() <= *policy.remove_before_offset;
            if (!expired && !oversized && !superseded) {
                break;
            }
            total -= oldest->size_bytes();
            candidates.push_back(oldest);
        }
    }

    for (const auto& seg : candidates) {
        // The rename is the commit point: once it has happened a restart will
        // not load the segment, so the in-memory log start moves forward with
        // it. If the rename fails, the segment stays and retention stops
        // here, so the log start never runs ahead of the files.
        if (Status marked = seg->mark_deleted(); !marked.ok()) {
            result.errors.push_back(marked.error().to_string());
            break;
        }
        {
            // Advance the log start before unlinking, so no new read can
            // resolve a segment that is about to disappear.
            const std::scoped_lock lock(mu_);
            RIVET_ASSERT(!segments_.empty() && segments_.front() == seg,
                         "retention removes segments from the front in order");
            segments_.erase(segments_.begin());
            log_start_offset_ = segments_.front()->base_offset();
        }
        result.bytes_removed += seg->size_bytes();
        ++result.segments_removed;
        if (Status removed = seg->finish_removal(); !removed.ok()) {
            // Startup removes .deleted remnants; report and carry on.
            result.errors.push_back(removed.error().to_string());
        }
    }
    {
        const std::scoped_lock lock(mu_);
        result.log_start_offset = log_start_offset_;
    }
    return result;
}

Result<FetchResult> PartitionLog::read(std::uint64_t offset, std::uint32_t max_bytes) const {
    std::shared_ptr<Segment> seg;
    std::uint64_t end_position = std::numeric_limits<std::uint64_t>::max();
    FetchResult out;
    {
        const std::scoped_lock lock(mu_);
        if (state_ == PartitionState::failed) {
            return unavailable(failure_reason_);
        }
        out.offsets = PartitionOffsets{log_start_offset_, high_watermark_, log_end_offset_};
        if (offset < log_start_offset_ || offset > high_watermark_) {
            return make_error(ErrorCode::offset_out_of_range,
                              "offset {} is outside [{}, {}] (log start, high watermark)", offset,
                              log_start_offset_, high_watermark_);
        }
        if (offset == high_watermark_) {
            out.next_offset = offset;
            return out;
        }
        // Last segment whose base offset is <= offset.
        const auto it = std::upper_bound(segments_.begin(), segments_.end(), offset,
                                         [](std::uint64_t o, const std::shared_ptr<Segment>& s) {
                                             return o < s->base_offset();
                                         });
        RIVET_ASSERT(it != segments_.begin(), "offset at or above log start has a segment");
        seg = *std::prev(it);
        if (offset >= seg->next_offset() && it != segments_.end()) {
            // The offset lies in a gap removed by a repair (ADR 0006): serve
            // from the first offset after it. A sealed segment's end never
            // changes, and a gap is always followed by a segment.
            seg = *it;
            offset = seg->base_offset();
            if (offset >= high_watermark_) {
                // The gap ends the readable log (a repair kept offsets from
                // being reused with an empty segment): nothing to read yet,
                // and the next offset to read is the gap's end.
                out.next_offset = high_watermark_;
                return out;
            }
        }
        if (seg == segments_.back()) {
            end_position = active_visible_position_;
        }
    }
    Result<SegmentRead> slice = seg->read(offset, max_bytes, end_position);
    if (!slice.ok()) {
        if (slice.code() == ErrorCode::corrupt_data) {
            fail("read found corruption: " + slice.error().message());
        }
        return std::move(slice).error();
    }
    out.next_offset = slice->next_offset;
    out.data = std::move(slice->data);
    return out;
}

Result<std::optional<std::uint64_t>> PartitionLog::offset_for_timestamp(
    std::int64_t timestamp_ms) const {
    std::vector<std::shared_ptr<Segment>> segments;
    std::uint64_t active_limit = 0;
    std::uint64_t log_start = 0;
    {
        const std::scoped_lock lock(mu_);
        if (state_ == PartitionState::failed) {
            return unavailable(failure_reason_);
        }
        segments = segments_;
        active_limit = active_visible_position_;
        log_start = log_start_offset_;
    }
    for (std::size_t i = 0; i < segments.size(); ++i) {
        const auto& seg = segments[i];
        const bool is_active = i + 1 == segments.size();
        if (!is_active) {
            const auto newest = seg->max_timestamp_ms();
            if (newest && *newest < timestamp_ms) {
                continue;  // every record in this segment is older
            }
        }
        RIVET_ASSIGN_OR_RETURN(
            const auto found,
            seg->offset_for_timestamp(
                timestamp_ms,
                is_active ? active_limit : std::numeric_limits<std::uint64_t>::max()));
        if (found) {
            return std::optional<std::uint64_t>(std::max(*found, log_start));
        }
    }
    return std::optional<std::uint64_t>();
}

Result<PinnedLog> PartitionLog::pin_visible() const {
    const std::scoped_lock lock(mu_);
    if (state_ == PartitionState::failed) {
        return unavailable(failure_reason_);
    }
    PinnedLog out{.log_start_offset = log_start_offset_, .high_watermark = high_watermark_};
    out.segments.reserve(segments_.size());
    for (std::size_t i = 0; i < segments_.size(); ++i) {
        const bool active = i + 1 == segments_.size();
        // Every sealed segment is wholly visible: rolling makes the sealed
        // segment's records visible under this mutex before the next one
        // becomes active.
        out.segments.push_back(
            PinnedSegment{.segment = segments_[i],
                          .length = active ? active_visible_position_ : segments_[i]->size_bytes(),
                          .sealed = !active});
    }
    return out;
}

PartitionOffsets PartitionLog::offsets() const {
    const std::scoped_lock lock(mu_);
    return PartitionOffsets{log_start_offset_, high_watermark_, log_end_offset_};
}

PartitionState PartitionLog::state() const {
    const std::scoped_lock lock(mu_);
    return state_;
}

std::string PartitionLog::failure_reason() const {
    const std::scoped_lock lock(mu_);
    return failure_reason_;
}

std::uint64_t PartitionLog::size_bytes() const {
    const std::scoped_lock lock(mu_);
    std::uint64_t total = 0;
    for (const auto& seg : segments_) {
        total += seg->size_bytes();
    }
    return total;
}

std::size_t PartitionLog::segment_count() const {
    const std::scoped_lock lock(mu_);
    return segments_.size();
}

}  // namespace rivet::storage
