#include "storage/segment_format.hpp"

#include <algorithm>
#include <format>
#include <iterator>

#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using record::BatchHeader;
using record::kBatchHeaderSize;

constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;

}  // namespace

Bytes encode_segment_header(const SegmentHeader& header) {
    Bytes out;
    out.reserve(kSegmentHeaderSize);
    ByteWriter w(out);
    w.u32(kSegmentMagic);
    w.u16(kSegmentFormatVersion);
    w.u16(header.flags);
    w.u64(header.base_offset);
    w.i64(header.created_ms);
    w.u32(0);
    w.u32(crc32c(out));
    return out;
}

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
    SegmentHeader h;
    RIVET_ASSIGN_OR_RETURN(h.flags, r.u16());
    RIVET_ASSIGN_OR_RETURN(h.base_offset, r.u64());
    RIVET_ASSIGN_OR_RETURN(h.created_ms, r.i64());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t reserved, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, r.u32());
    if (crc32c(data.first(28)) != crc) {
        return make_error(kCorrupt, "{}: segment header checksum mismatch", path.string());
    }
    if (reserved != 0) {
        return make_error(kCorrupt, "{}: segment header reserved field not zero", path.string());
    }
    if ((h.flags & ~kKnownSegmentFlags) != 0) {
        return make_error(ErrorCode::unsupported_format,
                          "{}: segment header has unknown flags {:#06x} (written by a newer "
                          "server?)",
                          path.string(), h.flags);
    }
    return h;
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

Result<std::optional<ByteSpan>> ChunkReader::view(std::uint64_t position, std::size_t length) {
    if (position > size_ || length > size_ - position) {
        return std::optional<ByteSpan>();
    }
    if (position < start_ || position + length > start_ + buffer_.size()) {
        const std::size_t want = static_cast<std::size_t>(
            std::min<std::uint64_t>(std::max(length, kChunkBytes), size_ - position));
        buffer_.resize(want);
        RIVET_TRY(io::read_exact(file_, position, buffer_, ErrorCode::io_error));
        start_ = position;
    }
    return std::optional<ByteSpan>(ByteSpan(buffer_).subspan(position - start_, length));
}

Result<ScanOutcome> scan_batches(const io::File& file, std::uint64_t file_size,
                                 std::uint64_t position, std::uint64_t next_offset,
                                 OffsetIndex* index, std::vector<ProducerBatch>* producers) {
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
        if (out.batches == 0) {
            out.first_timestamp_ms = header->first_timestamp_ms;
        }
        ++out.batches;
        out.max_timestamp_ms = out.max_timestamp_ms
                                   ? std::max(*out.max_timestamp_ms, header->max_timestamp_ms)
                                   : header->max_timestamp_ms;
        out.next_offset = header->next_offset();
        out.end_position = pos + header->batch_length;
    }
    return out;
}

Result<std::optional<FoundBatch>> find_batch_after(const io::File& file, std::uint64_t file_size,
                                                   std::uint64_t from,
                                                   std::uint64_t min_base_offset,
                                                   std::uint64_t min_position) {
    ChunkReader reader(file, file_size);
    // Batches are found by the first byte of their little-endian magic.
    constexpr auto kFirstMagicByte = static_cast<std::byte>(record::kBatchMagic & 0xFFU);
    std::uint64_t pos = std::max(from + 1, min_position);
    while (pos + kBatchHeaderSize <= file_size) {
        const std::size_t window = static_cast<std::size_t>(
            std::min<std::uint64_t>(ChunkReader::kChunkBytes, file_size - pos));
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
        if (header.ok() && header->batch_length <= file_size - candidate
            && header->base_offset >= min_base_offset) {
            RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> whole,
                                   reader.view(candidate, header->batch_length));
            if (whole && record::verify_batch_checksum(*whole, *header, kCorrupt).ok()) {
                return std::optional<FoundBatch>(
                    FoundBatch{.position = candidate, .header = *header});
            }
        }
        pos = candidate + 1;
    }
    return std::optional<FoundBatch>();
}

}  // namespace rivet::storage
