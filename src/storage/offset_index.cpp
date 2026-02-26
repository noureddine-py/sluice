#include "storage/offset_index.hpp"

#include <algorithm>

#include "base/assert.hpp"
#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::storage {

void OffsetIndex::on_batch(std::uint64_t batch_base_offset, std::uint32_t position,
                           std::uint32_t batch_length, std::int64_t batch_max_timestamp_ms) {
    RIVET_ASSERT(
        batch_base_offset >= base_offset_ && batch_base_offset - base_offset_ <= 0xFFFFFFFFULL,
        "batch offset outside the segment's relative range");
    const std::int64_t running = max_timestamp_ms_.has_value()
                                     ? std::max(*max_timestamp_ms_, batch_max_timestamp_ms)
                                     : batch_max_timestamp_ms;
    max_timestamp_ms_ = running;
    if (entries_.empty() || bytes_since_entry_ >= interval_bytes_) {
        entries_.push_back(IndexEntry{
            .relative_offset = static_cast<std::uint32_t>(batch_base_offset - base_offset_),
            .position = position,
            .max_timestamp_ms = running,
        });
        bytes_since_entry_ = 0;
    }
    bytes_since_entry_ += batch_length;
}

std::optional<IndexEntry> OffsetIndex::floor(std::uint64_t offset) const noexcept {
    if (entries_.empty() || offset < base_offset_) {
        return std::nullopt;
    }
    const std::uint64_t relative = offset - base_offset_;
    // First entry strictly greater, then step back one.
    const auto it = std::upper_bound(
        entries_.begin(), entries_.end(), relative,
        [](std::uint64_t rel, const IndexEntry& e) { return rel < e.relative_offset; });
    if (it == entries_.begin()) {
        return std::nullopt;
    }
    return *std::prev(it);
}

std::optional<IndexEntry> OffsetIndex::scan_start_for_timestamp(
    std::int64_t timestamp_ms) const noexcept {
    if (entries_.empty()) {
        return std::nullopt;
    }
    // Running maxima are non-decreasing, so binary search for the first entry
    // that reaches the timestamp. The batch we want is at or after the entry
    // before it. If no entry reaches it, unindexed batches after the last entry
    // still might, so the scan starts there.
    const auto it = std::lower_bound(
        entries_.begin(), entries_.end(), timestamp_ms,
        [](const IndexEntry& e, std::int64_t ts) { return e.max_timestamp_ms < ts; });
    if (it == entries_.begin()) {
        return entries_.front();
    }
    return *std::prev(it);
}

Bytes OffsetIndex::encode(std::uint32_t segment_size) const {
    Bytes entries;
    entries.reserve(entries_.size() * kIndexEntrySize);
    ByteWriter ew(entries);
    for (const IndexEntry& e : entries_) {
        ew.u32(e.relative_offset);
        ew.u32(e.position);
        ew.i64(e.max_timestamp_ms);
    }

    Bytes out;
    out.reserve(kIndexHeaderSize + entries.size());
    ByteWriter w(out);
    w.u32(kIndexMagic);
    w.u16(kIndexFormatVersion);
    w.u16(0);
    w.u64(base_offset_);
    w.u32(static_cast<std::uint32_t>(entries_.size()));
    w.u32(segment_size);
    w.u32(crc32c(entries));
    w.u32(crc32c(out));
    w.bytes(entries);
    return out;
}

OffsetIndex OffsetIndex::resume(std::uint64_t base_offset, std::uint32_t interval_bytes,
                                std::span<const IndexEntry> entries) {
    RIVET_ASSERT(!entries.empty(), "resuming an index needs at least one entry");
    OffsetIndex index(base_offset, interval_bytes);
    index.entries_.assign(entries.begin(), entries.end() - 1);
    // The dropped entry's running maximum already includes its own batch and
    // everything before it; re-adding that batch cannot raise it.
    index.max_timestamp_ms_ = entries.back().max_timestamp_ms;
    // Forces the next on_batch() to add an entry: the re-scanned batch.
    index.bytes_since_entry_ = interval_bytes;
    return index;
}

Result<OffsetIndex> OffsetIndex::decode(ByteSpan data, std::uint64_t base_offset,
                                        std::uint32_t segment_size, std::uint32_t interval_bytes) {
    constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;
    if (data.size() < kIndexHeaderSize) {
        return make_error(kCorrupt, "index truncated: {} bytes", data.size());
    }
    ByteReader r(data, kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t magic, r.u32());
    if (magic != kIndexMagic) {
        return make_error(kCorrupt, "bad index magic {:#010x}", magic);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, r.u16());
    if (version != kIndexFormatVersion) {
        return make_error(ErrorCode::unsupported_format, "unsupported index version {}", version);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t flags, r.u16());
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t stored_base, r.u64());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t count, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t stored_size, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t entries_crc, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t header_crc, r.u32());

    if (crc32c(data.first(28)) != header_crc) {
        return make_error(kCorrupt, "index header checksum mismatch");
    }
    if (flags != 0) {
        return make_error(kCorrupt, "index flags {:#x} not zero", flags);
    }
    if (stored_base != base_offset) {
        return make_error(kCorrupt, "index base offset {} does not match segment {}", stored_base,
                          base_offset);
    }
    if (stored_size != segment_size) {
        return make_error(kCorrupt, "index covers {} bytes but segment has {}", stored_size,
                          segment_size);
    }
    if (r.remaining() != static_cast<std::uint64_t>(count) * kIndexEntrySize) {
        return make_error(kCorrupt, "index declares {} entries but holds {} bytes of entries",
                          count, r.remaining());
    }
    if (crc32c(r.rest()) != entries_crc) {
        return make_error(kCorrupt, "index entries checksum mismatch");
    }

    OffsetIndex index(base_offset, interval_bytes);
    index.entries_.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        IndexEntry e;
        RIVET_ASSIGN_OR_RETURN(e.relative_offset, r.u32());
        RIVET_ASSIGN_OR_RETURN(e.position, r.u32());
        RIVET_ASSIGN_OR_RETURN(e.max_timestamp_ms, r.i64());
        if (e.position >= segment_size) {
            return make_error(kCorrupt, "index entry {} position {} outside segment of {} bytes", i,
                              e.position, segment_size);
        }
        if (!index.entries_.empty()) {
            const IndexEntry& prev = index.entries_.back();
            if (e.relative_offset <= prev.relative_offset || e.position <= prev.position
                || e.max_timestamp_ms < prev.max_timestamp_ms) {
                return make_error(kCorrupt, "index entry {} is not monotonic", i);
            }
        }
        index.entries_.push_back(e);
    }
    if (!index.entries_.empty()) {
        index.max_timestamp_ms_ = index.entries_.back().max_timestamp_ms;
    }
    return index;
}

}  // namespace rivet::storage
