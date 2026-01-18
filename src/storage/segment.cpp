#include "storage/segment.hpp"

#include <algorithm>
#include <charconv>
#include <format>

#include "base/assert.hpp"
#include "base/checked.hpp"
#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using record::BatchHeader;
using record::kBatchHeaderSize;

constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;
// Recovery accepts any batch the format allows; the configured limit may have
// been lowered since the batch was written.
constexpr std::uint32_t kScanBatchLimit = record::BatchLimits::kMaxBatchBytesCap;
constexpr std::size_t kScanChunkBytes = 1U << 20U;

Bytes encode_segment_header(std::uint64_t base_offset, std::int64_t created_ms) {
    Bytes out;
    out.reserve(kSegmentHeaderSize);
    ByteWriter w(out);
    w.u32(kSegmentMagic);
    w.u16(kSegmentFormatVersion);
    w.u16(0);
    w.u64(base_offset);
    w.i64(created_ms);
    w.u32(0);
    w.u32(crc32c(out));
    return out;
}

struct SegmentHeader {
    std::uint64_t base_offset = 0;
    std::int64_t created_ms = 0;
};

Result<SegmentHeader> decode_segment_header(ByteSpan data, const fs::path& path) {
    ByteReader r(data, kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t magic, r.u32());
    if (magic != kSegmentMagic) {
        return make_error(kCorrupt, "{}: bad segment magic {:#010x}", path.string(), magic);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, r.u16());
    if (version != kSegmentFormatVersion) {
        return make_error(ErrorCode::unsupported_format, "{}: unsupported segment version {}",
                          path.string(), version);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t flags, r.u16());
    SegmentHeader h;
    RIVET_ASSIGN_OR_RETURN(h.base_offset, r.u64());
    RIVET_ASSIGN_OR_RETURN(h.created_ms, r.i64());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t reserved, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, r.u32());
    if (crc32c(data.first(28)) != crc) {
        return make_error(kCorrupt, "{}: segment header checksum mismatch", path.string());
    }
    if (flags != 0 || reserved != 0) {
        return make_error(kCorrupt, "{}: segment header reserved fields not zero", path.string());
    }
    return h;
}

// Sequential reader over a file with a refillable window, so scans issue one
// large read per chunk instead of one small read per batch header.
class ChunkReader {
  public:
    ChunkReader(const io::File& file, std::uint64_t file_size) : file_(file), size_(file_size) {}

    // Returns a view of [position, position + length), or nullopt if that range
    // extends past the end of the file. The view is invalidated by the next
    // call.
    Result<std::optional<ByteSpan>> view(std::uint64_t position, std::size_t length) {
        if (position > size_ || length > size_ - position) {
            return std::optional<ByteSpan>();
        }
        if (position < start_ || position + length > start_ + buffer_.size()) {
            const std::size_t want = static_cast<std::size_t>(
                std::min<std::uint64_t>(std::max(length, kScanChunkBytes), size_ - position));
            buffer_.resize(want);
            RIVET_TRY(io::read_exact(file_, position, buffer_, ErrorCode::io_error));
            start_ = position;
        }
        return std::optional<ByteSpan>(ByteSpan(buffer_).subspan(position - start_, length));
    }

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
    std::string invalid_reason{};  // non-empty if the scan stopped before EOF
};

// Walks batches from `position`, expecting contiguous offsets from
// `next_offset`, until EOF or the first batch that is not valid. I/O errors are
// returned as errors; invalid data ends the scan and is described in the
// outcome. Valid batches are added to `index` when it is non-null.
Result<ScanOutcome> scan_batches(const io::File& file, std::uint64_t file_size,
                                 std::uint64_t position, std::uint64_t next_offset,
                                 OffsetIndex* index,
                                 std::vector<ProducerBatch>* producers = nullptr) {
    ChunkReader reader(file, file_size);
    ScanOutcome out{.end_position = position, .next_offset = next_offset};
    while (out.end_position < file_size) {
        const std::uint64_t pos = out.end_position;
        RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> head,
                               reader.view(pos, kBatchHeaderSize));
        if (!head) {
            out.invalid_reason = std::format("incomplete batch header at position {} ({} bytes)",
                                             pos, file_size - pos);
            break;
        }
        const Result<BatchHeader> header =
            record::decode_batch_header(*head, kScanBatchLimit, kCorrupt);
        if (!header.ok()) {
            out.invalid_reason = std::format("invalid batch header at position {}: {}", pos,
                                             header.error().message());
            break;
        }
        if (header->base_offset != out.next_offset) {
            out.invalid_reason = std::format("batch at position {} has base offset {}, expected {}",
                                             pos, header->base_offset, out.next_offset);
            break;
        }
        RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> whole,
                               reader.view(pos, header->batch_length));
        if (!whole) {
            out.invalid_reason =
                std::format("batch at position {} declares {} bytes but only {} remain", pos,
                            header->batch_length, file_size - pos);
            break;
        }
        const Status crc = record::verify_batch_checksum(*whole, *header, kCorrupt);
        if (!crc.ok()) {
            out.invalid_reason =
                std::format("batch at position {}: {}", pos, crc.error().message());
            break;
        }
        if (index != nullptr) {
            index->on_batch(header->base_offset, static_cast<std::uint32_t>(pos),
                            header->batch_length, header->max_timestamp_ms);
        }
        if (const std::optional<record::ProducerInfo>& producer = header->producer;
            producers != nullptr && producer.has_value()) {
            producers->push_back(ProducerBatch{.producer = *producer,
                                               .base_offset = header->base_offset,
                                               .record_count = header->record_count});
        }
        out.max_timestamp_ms = out.max_timestamp_ms
                                   ? std::max(*out.max_timestamp_ms, header->max_timestamp_ms)
                                   : header->max_timestamp_ms;
        out.next_offset = header->next_offset();
        out.end_position = pos + header->batch_length;
    }
    return out;
}

// Looks for any checksum-valid batch starting strictly after `from`. Finding
// one means the damage at `from` is followed by real data, i.e. mid-log
// corruption rather than a torn tail.
Result<std::optional<std::uint64_t>> find_valid_batch_after(const io::File& file,
                                                            std::uint64_t file_size,
                                                            std::uint64_t from) {
    ChunkReader reader(file, file_size);
    // Batches are found by the first byte of their little-endian magic.
    constexpr auto kFirstMagicByte = static_cast<std::byte>(record::kBatchMagic & 0xFFU);
    std::uint64_t pos = from + 1;
    while (pos + kBatchHeaderSize <= file_size) {
        const std::size_t window =
            static_cast<std::size_t>(std::min<std::uint64_t>(kScanChunkBytes, file_size - pos));
        RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> chunk, reader.view(pos, window));
        if (!chunk) {
            break;  // cannot happen: the window lies within the file
        }
        const auto hit = std::find(chunk->begin(), chunk->end(), kFirstMagicByte);
        if (hit == chunk->end()) {
            pos += window;
            continue;
        }
        const std::uint64_t candidate =
            pos + static_cast<std::uint64_t>(std::distance(chunk->begin(), hit));
        if (candidate + kBatchHeaderSize > file_size) {
            break;
        }
        RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> head,
                               reader.view(candidate, kBatchHeaderSize));
        if (!head) {
            break;  // cannot happen: the bounds were checked above
        }
        const Result<BatchHeader> header =
            record::decode_batch_header(*head, kScanBatchLimit, kCorrupt);
        if (header.ok() && header->batch_length <= file_size - candidate) {
            RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> whole,
                                   reader.view(candidate, header->batch_length));
            if (whole && record::verify_batch_checksum(*whole, *header, kCorrupt).ok()) {
                return std::optional<std::uint64_t>(candidate);
            }
        }
        pos = candidate + 1;
    }
    return std::optional<std::uint64_t>();
}

Result<SegmentHeader> read_segment_header(const io::File& file, std::uint64_t base_offset) {
    Bytes buf(kSegmentHeaderSize);
    RIVET_TRY(io::read_exact(file, 0, buf, kCorrupt));
    RIVET_ASSIGN_OR_RETURN(const SegmentHeader h, decode_segment_header(buf, file.path()));
    if (h.base_offset != base_offset) {
        return make_error(kCorrupt, "{}: header base offset {} does not match file name",
                          file.path().string(), h.base_offset);
    }
    return h;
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
                 const SegmentOptions& options)
    : fs_(&fs),
      dir_(std::move(dir)),
      base_offset_(base_offset),
      created_ms_(created_ms),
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
    RIVET_TRY(file->write_at(0, encode_segment_header(base_offset, created_ms)));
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
    auto segment = std::make_shared<Segment>(Passkey{}, fs, dir, base_offset, header.created_ms,
                                             std::move(file), std::move(*index), size,
                                             scan.next_offset, max_ts, true, options);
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
                                                      SegmentRecovery& recovery) {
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
        RIVET_TRY(file->write_at(0, encode_segment_header(base_offset, now_ms)));
        RIVET_TRY(file->sync());
        recovery.header_rewritten = true;
        recovery.truncated_bytes = size;
        return std::make_shared<Segment>(Passkey{}, fs, dir, base_offset, now_ms, std::move(file),
                                         OffsetIndex(base_offset, options.index_interval_bytes),
                                         kSegmentHeaderSize, base_offset, std::nullopt, false,
                                         options);
    }

    OffsetIndex index(base_offset, options.index_interval_bytes);
    RIVET_ASSIGN_OR_RETURN(const ScanOutcome scan,
                           scan_batches(*file, size, kSegmentHeaderSize, base_offset, &index,
                                        &recovery.producer_batches));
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
                                     scan.next_offset, scan.max_timestamp_ms, false, options);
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
    Bytes encoded;
    {
        const std::scoped_lock lock(mu_);
        encoded = index_.encode(static_cast<std::uint32_t>(size_));
    }
    return io::write_file_atomically(*fs_, index_path(), encoded);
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
