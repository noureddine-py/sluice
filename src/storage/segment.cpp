#include "storage/segment.hpp"

#include <algorithm>
#include <charconv>
#include <format>

#include "base/assert.hpp"
#include "base/checked.hpp"
#include "base/try.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using record::BatchHeader;
using record::kBatchHeaderSize;

constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;

// Whether any checksum-valid batch starts after `from`: the damage at `from`
// is then mid-log corruption rather than a torn tail.
Result<std::optional<std::uint64_t>> find_valid_batch_after(const io::File& file,
                                                            std::uint64_t file_size,
                                                            std::uint64_t from) {
    RIVET_ASSIGN_OR_RETURN(const std::optional<FoundBatch> found,
                           find_batch_after(file, file_size, from));
    if (!found) {
        return std::optional<std::uint64_t>();
    }
    return std::optional<std::uint64_t>(found->position);
}

}  // namespace

std::string segment_file_name(std::uint64_t base_offset) {
    return std::format("{:020}.log", base_offset);
}

std::string index_file_name(std::uint64_t base_offset) {
    return std::format("{:020}.idx", base_offset);
}

std::optional<std::uint64_t> parse_segment_file_name(std::string_view name) {
    constexpr std::string_view kSuffix = ".log";
    if (name.size() != 20 + kSuffix.size() || !name.ends_with(kSuffix)) {
        return std::nullopt;
    }
    const std::string_view digits = name.substr(0, 20);
    if (!std::all_of(digits.begin(), digits.end(), [](char c) { return c >= '0' && c <= '9'; })) {
        return std::nullopt;
    }
    std::uint64_t value = 0;
    const auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), value);
    if (ec != std::errc() || ptr != digits.data() + digits.size()) {
        return std::nullopt;  // out of range for u64
    }
    return value;
}

Segment::Segment(Passkey, io::FileSystem& fs, fs::path dir, std::uint64_t base_offset,
                 std::int64_t created_ms, std::unique_ptr<io::File> file, OffsetIndex index,
                 std::uint64_t size, std::uint64_t next_offset,
                 std::optional<std::int64_t> max_timestamp_ms, bool sealed,
                 const SegmentOptions& options, bool follows_gap)
    : fs_(&fs),
      dir_(std::move(dir)),
      base_offset_(base_offset),
      created_ms_(created_ms),
      follows_gap_(follows_gap),
      file_(std::move(file)),
      options_(options),
      index_(std::move(index)),
      size_(size),
      next_offset_(next_offset),
      max_timestamp_ms_(max_timestamp_ms),
      sealed_(sealed) {}

Result<std::shared_ptr<Segment>> Segment::create(io::FileSystem& fs, const fs::path& dir,
                                                 std::uint64_t base_offset, std::int64_t created_ms,
                                                 const SegmentOptions& options) {
    const fs::path path = dir / segment_file_name(base_offset);
    RIVET_ASSIGN_OR_RETURN(auto file, fs.open(path, io::OpenMode::create_exclusive));
    RIVET_TRY(file->write_at(0, encode_segment_header(SegmentHeader{.base_offset = base_offset,
                                                                    .created_ms = created_ms})));
    RIVET_TRY(file->sync());
    return std::make_shared<Segment>(Passkey{}, fs, dir, base_offset, created_ms, std::move(file),
                                     OffsetIndex(base_offset, options.index_interval_bytes),
                                     kSegmentHeaderSize, base_offset, std::nullopt, false, options);
}

Result<std::shared_ptr<Segment>> Segment::open_sealed(io::FileSystem& fs, const fs::path& dir,
                                                      std::uint64_t base_offset,
                                                      const SegmentOptions& options,
                                                      SegmentRecovery& recovery) {
    const fs::path path = dir / segment_file_name(base_offset);
    RIVET_ASSIGN_OR_RETURN(auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
    if (size < kSegmentHeaderSize || size > 0xFFFFFFFFULL) {
        return make_error(kCorrupt, "{}: sealed segment size {} is invalid", path.string(), size);
    }
    RIVET_ASSIGN_OR_RETURN(const SegmentHeader header, read_segment_header(*file, base_offset));

    // Use the stored index if it validates against the segment as it is now.
    std::optional<OffsetIndex> index;
    const fs::path idx_path = dir / index_file_name(base_offset);
    RIVET_ASSIGN_OR_RETURN(const bool has_index, fs.exists(idx_path));
    if (has_index) {
        const std::uint64_t max_index_bytes =
            kIndexHeaderSize + kIndexEntrySize * (size / kBatchHeaderSize + 1);
        Result<OffsetIndex> loaded = [&]() -> Result<OffsetIndex> {
            RIVET_ASSIGN_OR_RETURN(const Bytes bytes, io::read_file(fs, idx_path, max_index_bytes));
            return OffsetIndex::decode(bytes, base_offset, static_cast<std::uint32_t>(size),
                                       options.index_interval_bytes);
        }();
        if (loaded.ok()) {
            index.emplace(std::move(loaded).value());
        } else {
            recovery.index_error = loaded.error().message();
        }
    }

    // Starting point for verification: the last indexed batch, or the first
    // batch when the index has to be rebuilt.
    std::uint64_t scan_position = kSegmentHeaderSize;
    std::uint64_t scan_offset = base_offset;
    std::optional<std::int64_t> indexed_max_ts;
    if (index && !index->entries().empty()) {
        const IndexEntry& last = index->entries().back();
        scan_position = last.position;
        scan_offset = base_offset + last.relative_offset;
        indexed_max_ts = last.max_timestamp_ms;
    } else {
        index.emplace(base_offset, options.index_interval_bytes);
        recovery.index_rebuilt = true;
    }

    OffsetIndex* rebuild_target = recovery.index_rebuilt ? &*index : nullptr;
    RIVET_ASSIGN_OR_RETURN(ScanOutcome scan,
                           scan_batches(*file, size, scan_position, scan_offset, rebuild_target));
    if (!scan.invalid_reason.empty() && !recovery.index_rebuilt) {
        // The stored index passed its own checks but disagrees with the log.
        // The log is the authority (delivery.md section 8): discard the index
        // and judge the segment by a full scan.
        recovery.index_error = "index disagrees with the log: " + scan.invalid_reason;
        recovery.index_rebuilt = true;
        index.emplace(base_offset, options.index_interval_bytes);
        indexed_max_ts.reset();
        RIVET_ASSIGN_OR_RETURN(scan,
                               scan_batches(*file, size, kSegmentHeaderSize, base_offset, &*index));
    }
    if (!scan.invalid_reason.empty()) {
        return make_error(kCorrupt, "{}: sealed segment is damaged: {}", path.string(),
                          scan.invalid_reason);
    }
    if (scan.next_offset == base_offset) {
        return make_error(kCorrupt, "{}: sealed segment contains no batches", path.string());
    }

    std::optional<std::int64_t> max_ts = scan.max_timestamp_ms;
    if (indexed_max_ts) {
        max_ts = max_ts ? std::max(*max_ts, *indexed_max_ts) : indexed_max_ts;
    }
    auto segment = std::make_shared<Segment>(
        Passkey{}, fs, dir, base_offset, header.created_ms, std::move(file), std::move(*index),
        size, scan.next_offset, max_ts, true, options, header.follows_gap());
    if (recovery.index_rebuilt) {
        // Best effort: a missing index only costs a scan at the next start.
        (void)segment->write_index();
    }
    return segment;
}

Result<std::shared_ptr<Segment>> Segment::open_active(io::FileSystem& fs, const fs::path& dir,
                                                      std::uint64_t base_offset,
                                                      std::int64_t now_ms,
                                                      const SegmentOptions& options,
                                                      SegmentRecovery& recovery,
                                                      const RecoveryCheckpoint* checkpoint) {
    const fs::path path = dir / segment_file_name(base_offset);
    RIVET_ASSIGN_OR_RETURN(auto file, fs.open(path, io::OpenMode::read_write));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
    if (size > kMaxSegmentBytes + record::BatchLimits::kMaxBatchBytesCap) {
        return make_error(kCorrupt, "{}: active segment size {} exceeds the format limit",
                          path.string(), size);
    }

    // A header that is short, or invalid with no valid batch anywhere after it,
    // means creation of this segment was interrupted before it held data.
    std::optional<SegmentHeader> header;
    if (size >= kSegmentHeaderSize) {
        Result<SegmentHeader> h = read_segment_header(*file, base_offset);
        if (h.ok()) {
            header = *h;
        } else if (h.code() == ErrorCode::unsupported_format) {
            return std::move(h).error();
        } else {
            RIVET_ASSIGN_OR_RETURN(const auto later, find_valid_batch_after(*file, size, 0));
            if (later) {
                return with_context(std::move(h).error(),
                                    std::format("active segment header is damaged but a valid "
                                                "batch exists at position {}",
                                                *later));
            }
        }
    }
    if (!header) {
        RIVET_TRY(file->truncate(0));
        RIVET_TRY(file->write_at(0, encode_segment_header(SegmentHeader{.base_offset = base_offset,
                                                                        .created_ms = now_ms})));
        RIVET_TRY(file->sync());
        recovery.header_rewritten = true;
        recovery.truncated_bytes = size;
        return std::make_shared<Segment>(Passkey{}, fs, dir, base_offset, now_ms, std::move(file),
                                         OffsetIndex(base_offset, options.index_interval_bytes),
                                         kSegmentHeaderSize, base_offset, std::nullopt, false,
                                         options);
    }

    OffsetIndex index(base_offset, options.index_interval_bytes);
    std::uint64_t scan_from = kSegmentHeaderSize;
    std::uint64_t scan_offset = base_offset;
    if (checkpoint != nullptr && !checkpoint->index.empty()) {
        if (size < checkpoint->durable_size) {
            return make_error(kCorrupt,
                              "{}: is {} bytes, shorter than the {} bytes its recovery checkpoint "
                              "records as durable",
                              path.string(), size, checkpoint->durable_size);
        }
        // The durable prefix from the last checkpointed batch on: it was
        // synced before the checkpoint was written, so any damage here is
        // damage to durable records, not a torn write.
        index = OffsetIndex::resume(base_offset, options.index_interval_bytes, checkpoint->index);
        const IndexEntry& last = checkpoint->index.back();
        RIVET_ASSIGN_OR_RETURN(const ScanOutcome prefix,
                               scan_batches(*file, checkpoint->durable_size, last.position,
                                            base_offset + last.relative_offset, &index));
        if (!prefix.invalid_reason.empty()) {
            return make_error(kCorrupt,
                              "{}: damage inside the {} bytes its recovery checkpoint records as "
                              "durable: {}",
                              path.string(), checkpoint->durable_size, prefix.invalid_reason);
        }
        if (prefix.next_offset != checkpoint->next_offset) {
            return make_error(kCorrupt,
                              "{}: the durable prefix ends at offset {} but its recovery "
                              "checkpoint records {}",
                              path.string(), prefix.next_offset, checkpoint->next_offset);
        }
        recovery.checkpoint_used = true;
        recovery.producer_batches = checkpoint->producers;
        recovery.scanned_bytes = checkpoint->durable_size - last.position;
        scan_from = checkpoint->durable_size;
        scan_offset = checkpoint->next_offset;
    }
    RIVET_ASSIGN_OR_RETURN(ScanOutcome scan, scan_batches(*file, size, scan_from, scan_offset,
                                                          &index, &recovery.producer_batches));
    recovery.scanned_bytes += scan.end_position - scan_from;
    scan.max_timestamp_ms = index.max_timestamp_ms();
    if (!scan.invalid_reason.empty()) {
        RIVET_ASSIGN_OR_RETURN(const auto later,
                               find_valid_batch_after(*file, size, scan.end_position));
        if (later) {
            return make_error(kCorrupt, "{}: mid-log corruption: {}; valid batch at position {}",
                              path.string(), scan.invalid_reason, *later);
        }
        RIVET_TRY(file->truncate(scan.end_position));
        RIVET_TRY(file->sync());
        recovery.truncated_bytes = size - scan.end_position;
        recovery.truncation_reason = scan.invalid_reason;
    }
    return std::make_shared<Segment>(Passkey{}, fs, dir, base_offset, header->created_ms,
                                     std::move(file), std::move(index), scan.end_position,
                                     scan.next_offset, scan.max_timestamp_ms, false, options,
                                     header->follows_gap());
}

std::uint64_t Segment::next_offset() const {
    const std::scoped_lock lock(mu_);
    return next_offset_;
}

std::uint64_t Segment::size_bytes() const {
    const std::scoped_lock lock(mu_);
    return size_;
}

std::optional<std::int64_t> Segment::max_timestamp_ms() const {
    const std::scoped_lock lock(mu_);
    return max_timestamp_ms_;
}

bool Segment::sealed() const {
    const std::scoped_lock lock(mu_);
    return sealed_;
}

fs::path Segment::log_path() const {
    return dir_ / segment_file_name(base_offset_);
}

fs::path Segment::index_path() const {
    return dir_ / index_file_name(base_offset_);
}

Status Segment::append(ByteSpan batch, const BatchHeader& header) {
    std::uint64_t position = 0;
    {
        const std::scoped_lock lock(mu_);
        RIVET_ASSERT(!sealed_, "append to a sealed segment");
        RIVET_ASSERT(header.base_offset == next_offset_,
                     "append must continue the offset sequence");
        RIVET_ASSERT(header.batch_length == batch.size(), "header describes the batch");
        position = size_;
    }
    if (position + batch.size() > 0xFFFFFFFFULL
        || header.next_offset() - base_offset_ > 0xFFFFFFFFULL) {
        return make_error(ErrorCode::internal, "append would exceed segment {} format limits",
                          base_offset_);
    }
    if (Status written = file_->write_at(position, batch); !written.ok()) {
        if (Status undone = file_->truncate(position); !undone.ok()) {
            return make_error(ErrorCode::storage_failure,
                              "append failed ({}) and truncating back to {} failed ({})",
                              written.error().message(), position, undone.error().message());
        }
        return written;
    }
    const std::scoped_lock lock(mu_);
    index_.on_batch(header.base_offset, static_cast<std::uint32_t>(position), header.batch_length,
                    header.max_timestamp_ms);
    size_ = position + batch.size();
    next_offset_ = header.next_offset();
    max_timestamp_ms_ = max_timestamp_ms_ ? std::max(*max_timestamp_ms_, header.max_timestamp_ms)
                                          : header.max_timestamp_ms;
    return {};
}

Status Segment::sync() {
    if (Status s = file_->sync_data(); !s.ok()) {
        return Error(ErrorCode::storage_failure, s.error().message());
    }
    return {};
}

Status Segment::seal() {
    RIVET_TRY(sync());
    const std::scoped_lock lock(mu_);
    sealed_ = true;
    return {};
}

Status Segment::write_index() const {
    return io::write_file_atomically(*fs_, index_path(), encode_index());
}

Bytes Segment::encode_index() const {
    const std::scoped_lock lock(mu_);
    return index_.encode(static_cast<std::uint32_t>(size_));
}

std::vector<IndexEntry> Segment::index_entries() const {
    const std::scoped_lock lock(mu_);
    return index_.entries();
}

Status Segment::read_raw(std::uint64_t position, MutableByteSpan out) const {
    return io::read_exact(*file_, position, out, ErrorCode::io_error);
}

Result<Segment::Located> Segment::locate(std::uint64_t offset, std::uint64_t position,
                                         std::uint64_t limit) const {
    Bytes head(kBatchHeaderSize);
    for (;;) {
        if (position + kBatchHeaderSize > limit) {
            return make_error(ErrorCode::offset_out_of_range,
                              "offset {} is not below the readable end of segment {}", offset,
                              base_offset_);
        }
        RIVET_TRY(io::read_exact(*file_, position, head, kCorrupt));
        RIVET_ASSIGN_OR_RETURN(const BatchHeader h,
                               record::decode_batch_header(head, kScanBatchLimit, kCorrupt));
        if (h.next_offset() > offset) {
            if (h.base_offset > offset) {
                return make_error(kCorrupt, "{}: batch at position {} starts at offset {}, past {}",
                                  log_path().string(), position, h.base_offset, offset);
            }
            return Located{position, h};
        }
        position += h.batch_length;
    }
}

Result<Segment::Located> Segment::locate_via_index(std::uint64_t offset,
                                                   std::uint64_t limit) const {
    std::optional<IndexEntry> entry;
    {
        const std::scoped_lock lock(mu_);
        entry = index_.floor(offset);
    }
    if (!entry) {
        return locate(offset, kSegmentHeaderSize, limit);
    }
    Result<Located> found = locate(offset, entry->position, limit);
    if (found.ok() || found.code() != kCorrupt) {
        return found;
    }
    // The index led to something that is not a batch boundary. The log is
    // the authority: rebuild the index from it and look again from the start,
    // so a wrong index can cost a scan but never fail a healthy segment.
    if (Status rebuilt = rebuild_index(); !rebuilt.ok()) {
        return std::move(rebuilt).error();
    }
    return locate(offset, kSegmentHeaderSize, limit);
}

Status Segment::rebuild_index() const {
    std::uint64_t size = 0;
    {
        const std::scoped_lock lock(mu_);
        size = size_;
    }
    OffsetIndex fresh(base_offset_, options_.index_interval_bytes);
    RIVET_ASSIGN_OR_RETURN(const ScanOutcome scan,
                           scan_batches(*file_, size, kSegmentHeaderSize, base_offset_, &fresh));
    if (!scan.invalid_reason.empty()) {
        return make_error(kCorrupt, "{}: {}", log_path().string(), scan.invalid_reason);
    }
    const std::scoped_lock lock(mu_);
    index_ = std::move(fresh);
    return {};
}

Result<SegmentRead> Segment::read(std::uint64_t offset, std::uint32_t max_bytes,
                                  std::uint64_t end_position) const {
    std::uint64_t limit = 0;
    {
        const std::scoped_lock lock(mu_);
        limit = std::min(end_position, size_);
    }
    const fs::path path = log_path();
    RIVET_ASSIGN_OR_RETURN(const Located located, locate_via_index(offset, limit));
    const std::uint64_t position = located.position;
    const BatchHeader& first = located.header;

    // One read covers as many whole batches as fit in the budget; the first
    // batch is always included even if it alone exceeds the budget.
    const std::uint64_t available = limit - position;
    const std::uint64_t want =
        std::min<std::uint64_t>(available, std::max<std::uint64_t>(max_bytes, first.batch_length));
    SegmentRead out;
    out.data.resize(static_cast<std::size_t>(want));
    RIVET_TRY(io::read_exact(*file_, position, out.data, kCorrupt));

    std::size_t used = 0;
    out.first_offset = first.base_offset;
    out.next_offset = first.base_offset;
    while (used + kBatchHeaderSize <= out.data.size()) {
        const ByteSpan rest = ByteSpan(out.data).subspan(used);
        RIVET_ASSIGN_OR_RETURN(const BatchHeader h,
                               record::decode_batch_header(rest, kScanBatchLimit, kCorrupt));
        if (h.batch_length > rest.size()) {
            break;  // partial batch at the end of the budget
        }
        if (h.base_offset != out.next_offset) {
            return make_error(kCorrupt, "{}: offset gap at position {}: expected {}, found {}",
                              path.string(), position + used, out.next_offset, h.base_offset);
        }
        if (Status crc = record::verify_batch_checksum(rest, h, kCorrupt); !crc.ok()) {
            return with_context(std::move(crc).error(),
                                std::format("{} position {}", path.string(), position + used));
        }
        used += h.batch_length;
        out.next_offset = h.next_offset();
        ++out.batch_count;
    }
    RIVET_ASSERT(out.batch_count > 0, "the first batch always fits the read");
    out.data.resize(used);
    out.end_position = position + used;
    return out;
}

Result<std::optional<std::uint64_t>> Segment::offset_for_timestamp(
    std::int64_t timestamp_ms, std::uint64_t end_position) const {
    std::uint64_t position = kSegmentHeaderSize;
    std::uint64_t limit = 0;
    {
        const std::scoped_lock lock(mu_);
        limit = std::min(end_position, size_);
        if (const auto entry = index_.scan_start_for_timestamp(timestamp_ms)) {
            position = entry->position;
        }
    }
    Bytes head(kBatchHeaderSize);
    while (position + kBatchHeaderSize <= limit) {
        RIVET_TRY(io::read_exact(*file_, position, head, kCorrupt));
        RIVET_ASSIGN_OR_RETURN(const BatchHeader h,
                               record::decode_batch_header(head, kScanBatchLimit, kCorrupt));
        if (h.max_timestamp_ms >= timestamp_ms) {
            // Every record before this batch is older. Within it, timestamps
            // need not be ordered, so the answer is the first record (in
            // offset order) whose timestamp reaches the target.
            Bytes batch(h.batch_length);
            RIVET_TRY(io::read_exact(*file_, position, batch, kCorrupt));
            RIVET_TRY(record::verify_batch_checksum(batch, h, kCorrupt));
            record::RecordIterator records(batch, h, kCorrupt);
            for (;;) {
                RIVET_ASSIGN_OR_RETURN(auto rec, records.next());
                if (!rec) {
                    break;
                }
                if (rec->timestamp_ms >= timestamp_ms) {
                    return std::optional<std::uint64_t>(rec->offset);
                }
            }
            return make_error(kCorrupt,
                              "{}: batch at position {} claims max timestamp {} that "
                              "no record has",
                              log_path().string(), position, h.max_timestamp_ms);
        }
        position += h.batch_length;
    }
    return std::optional<std::uint64_t>();
}

Status Segment::mark_deleted() {
    fs::path doomed = log_path();
    doomed += ".deleted";
    return fs_->rename(log_path(), doomed);
}

Status Segment::finish_removal() {
    fs::path doomed = log_path();
    doomed += ".deleted";
    RIVET_TRY(fs_->sync_directory(dir_));
    if (Status s = fs_->remove_file(index_path()); !s.ok() && s.code() != ErrorCode::not_found) {
        return s;
    }
    RIVET_TRY(fs_->remove_file(doomed));
    return fs_->sync_directory(dir_);
}

Status Segment::remove_files() {
    RIVET_TRY(mark_deleted());
    return finish_removal();
}

}  // namespace rivet::storage
