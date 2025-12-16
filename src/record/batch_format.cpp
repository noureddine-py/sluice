#include "record/batch_format.hpp"

#include <algorithm>
#include <limits>
#include <zstd.h>

#include "base/checked.hpp"
#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::record {
namespace {

// Smallest possible record body: attributes, timestamp, header count, value
// length.
constexpr std::size_t kMinRecordBody = 1 + 8 + 2 + 4;

Status check_limit(std::uint32_t value, std::uint32_t cap, std::string_view name) {
    if (value == 0 || value > cap) {
        return make_error(ErrorCode::invalid_argument, "{} must be in [1, {}], got {}", name, cap,
                          value);
    }
    return {};
}

// Parses one record starting at the reader's position. All lengths are checked
// against the enclosing record length, so a hostile length can never cause a
// read or allocation beyond the batch.
Result<RecordView> parse_record(ByteReader& batch_reader, std::uint64_t offset,
                                ErrorCode error_code) {
    const std::size_t start = batch_reader.position();
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t record_length, batch_reader.u32());
    if (record_length < kMinRecordBody) {
        return make_error(error_code, "record at offset {} has length {} below minimum {}", offset,
                          record_length, kMinRecordBody);
    }
    RIVET_ASSIGN_OR_RETURN(const ByteSpan body, batch_reader.bytes(record_length));
    ByteReader r(body, error_code);

    RecordView rec;
    rec.offset = offset;
    RIVET_ASSIGN_OR_RETURN(const std::uint8_t attributes, r.u8());
    if ((attributes & ~kRecordAttrHasKey) != 0) {
        return make_error(error_code, "record at offset {} has unknown attributes {:#x}", offset,
                          attributes);
    }
    RIVET_ASSIGN_OR_RETURN(rec.timestamp_ms, r.i64());
    if ((attributes & kRecordAttrHasKey) != 0) {
        RIVET_ASSIGN_OR_RETURN(const std::string_view key, r.string16(r.remaining()));
        rec.key = as_bytes(key);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t header_count, r.u16());
    // Each header needs at least four bytes, which bounds the reservation by
    // the bytes actually present.
    rec.headers.reserve(std::min<std::size_t>(header_count, r.remaining() / 4));
    for (std::uint16_t i = 0; i < header_count; ++i) {
        RIVET_ASSIGN_OR_RETURN(const std::string_view name, r.string16(r.remaining()));
        RIVET_ASSIGN_OR_RETURN(const std::string_view value, r.string16(r.remaining()));
        rec.headers.push_back(HeaderView{name, as_bytes(value)});
    }
    RIVET_ASSIGN_OR_RETURN(rec.value, r.bytes32(r.remaining()));
    if (r.remaining() != 0) {
        return make_error(error_code,
                          "record at offset {} (batch position {}) has {} trailing bytes", offset,
                          start, r.remaining());
    }
    return rec;
}

}  // namespace

Status BatchLimits::validate() const {
    RIVET_TRY(check_limit(max_batch_bytes, kMaxBatchBytesCap, "max_batch_bytes"));
    if (max_batch_bytes < kBatchHeaderSize + 4 + kMinRecordBody) {
        return make_error(ErrorCode::invalid_argument, "max_batch_bytes {} cannot hold a record",
                          max_batch_bytes);
    }
    RIVET_TRY(check_limit(max_records, kMaxRecordsCap, "max_records"));
    RIVET_TRY(check_limit(max_value_bytes, kMaxValueBytesCap, "max_value_bytes"));
    RIVET_TRY(check_limit(max_key_bytes, kMaxShortFieldCap, "max_key_bytes"));
    RIVET_TRY(check_limit(max_headers, kMaxHeadersCap, "max_headers"));
    RIVET_TRY(check_limit(max_header_name_bytes, kMaxShortFieldCap, "max_header_name_bytes"));
    RIVET_TRY(check_limit(max_header_value_bytes, kMaxShortFieldCap, "max_header_value_bytes"));
    RIVET_TRY(check_limit(max_metadata_bytes, kMaxMetadataBytesCap, "max_metadata_bytes"));
    RIVET_TRY(
        check_limit(max_uncompressed_bytes, kMaxUncompressedBytesCap, "max_uncompressed_bytes"));
    return {};
}

Result<BatchHeader> decode_batch_header(ByteSpan data, std::uint32_t max_batch_bytes,
                                        ErrorCode error_code) {
    if (data.size() < kBatchHeaderSize) {
        return make_error(error_code, "batch header truncated: {} of {} bytes", data.size(),
                          kBatchHeaderSize);
    }
    ByteReader r(data.first(kBatchHeaderSize), error_code);
    BatchHeader h;
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t magic, r.u32());
    if (magic != kBatchMagic) {
        return make_error(error_code, "bad batch magic {:#010x}", magic);
    }
    RIVET_ASSIGN_OR_RETURN(h.batch_length, r.u32());
    RIVET_ASSIGN_OR_RETURN(h.crc, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, r.u16());
    if (version != kBatchFormatVersion) {
        return make_error(ErrorCode::unsupported_format, "unsupported batch format version {}",
                          version);
    }
    RIVET_ASSIGN_OR_RETURN(h.attributes, r.u16());
    RIVET_ASSIGN_OR_RETURN(h.base_offset, r.u64());
    RIVET_ASSIGN_OR_RETURN(h.record_count, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t reserved1, r.u32());
    RIVET_ASSIGN_OR_RETURN(h.first_timestamp_ms, r.i64());
    RIVET_ASSIGN_OR_RETURN(h.max_timestamp_ms, r.i64());
    ProducerInfo producer;
    RIVET_ASSIGN_OR_RETURN(producer.producer_id, r.u64());
    RIVET_ASSIGN_OR_RETURN(producer.producer_epoch, r.u16());
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t reserved2, r.u16());
    RIVET_ASSIGN_OR_RETURN(producer.base_sequence, r.u32());

    if (h.batch_length < kBatchHeaderSize) {
        return make_error(error_code, "batch length {} is shorter than the header", h.batch_length);
    }
    // Beyond the format's hard cap the length field cannot be genuine; within
    // it but above the configured limit the batch is merely too large.
    if (h.batch_length > record::BatchLimits::kMaxBatchBytesCap) {
        return make_error(error_code, "batch length {} exceeds the format limit {}", h.batch_length,
                          BatchLimits::kMaxBatchBytesCap);
    }
    if (h.batch_length > max_batch_bytes) {
        return make_error(ErrorCode::record_too_large, "batch length {} exceeds limit {}",
                          h.batch_length, max_batch_bytes);
    }
    if ((h.attributes & ~kKnownBatchAttributes) != 0) {
        return make_error(error_code, "unknown batch attributes {:#06x}", h.attributes);
    }
    if (h.compression() != Compression::none && h.compression() != Compression::zstd) {
        return make_error(ErrorCode::unsupported, "batch compression codec {} is not supported",
                          static_cast<unsigned>(h.compression()));
    }
    if (reserved1 != 0 || reserved2 != 0) {
        return make_error(error_code, "batch reserved fields are not zero");
    }
    if (h.record_count == 0) {
        return make_error(error_code, "batch has no records");
    }
    if (!checked_add<std::uint64_t>(h.base_offset, h.record_count)
        || h.base_offset + h.record_count
               > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        return make_error(error_code, "batch offsets overflow: base {} count {}", h.base_offset,
                          h.record_count);
    }
    if (h.max_timestamp_ms < h.first_timestamp_ms) {
        return make_error(error_code, "batch max timestamp {} precedes first timestamp {}",
                          h.max_timestamp_ms, h.first_timestamp_ms);
    }
    if ((h.attributes & kAttrHasProducer) != 0) {
        h.producer = producer;
    } else if (producer != ProducerInfo{}) {
        return make_error(error_code, "producer fields set without the producer attribute");
    }
    return h;
}

Status verify_batch_checksum(ByteSpan batch, const BatchHeader& header, ErrorCode error_code) {
    if (batch.size() < header.batch_length) {
        return make_error(error_code, "batch truncated: {} of {} bytes", batch.size(),
                          header.batch_length);
    }
    const std::uint32_t actual =
        crc32c(batch.subspan(kCrcCoverageStart, header.batch_length - kCrcCoverageStart));
    if (actual != header.crc) {
        return make_error(error_code,
                          "batch checksum mismatch at base offset {}: stored {:#010x}"
                          ", computed {:#010x}",
                          header.base_offset, header.crc, actual);
    }
    return {};
}

Result<BatchHeader> validate_batch(ByteSpan batch, const BatchLimits& limits,
                                   ErrorCode error_code) {
    RIVET_ASSIGN_OR_RETURN(BatchHeader header,
                           decode_batch_header(batch, limits.max_batch_bytes, error_code));
    if (batch.size() != header.batch_length) {
        return make_error(error_code, "batch length field {} does not match {} bytes supplied",
                          header.batch_length, batch.size());
    }
    RIVET_TRY(verify_batch_checksum(batch, header, error_code));
    if (header.record_count > limits.max_records) {
        return make_error(ErrorCode::record_too_large, "batch has {} records, limit {}",
                          header.record_count, limits.max_records);
    }

    RecordIterator it(batch, header, error_code, limits.max_uncompressed_bytes);
    std::int64_t max_ts = std::numeric_limits<std::int64_t>::min();
    std::uint32_t seen = 0;
    for (;;) {
        RIVET_ASSIGN_OR_RETURN(std::optional<RecordView> rec, it.next());
        if (!rec) {
            break;
        }
        const Status sized = check_record_limits(
            rec->key, std::span<const HeaderView>(rec->headers), rec->value.size(), limits);
        if (!sized.ok()) {
            return with_context(sized.error(), std::format("record at offset {}", rec->offset));
        }
        if (seen == 0 && rec->timestamp_ms != header.first_timestamp_ms) {
            return make_error(error_code, "first record timestamp {} != batch first timestamp {}",
                              rec->timestamp_ms, header.first_timestamp_ms);
        }
        max_ts = std::max(max_ts, rec->timestamp_ms);
        ++seen;
    }
    if (max_ts != header.max_timestamp_ms) {
        return make_error(error_code, "batch max timestamp {} != largest record timestamp {}",
                          header.max_timestamp_ms, max_ts);
    }
    return header;
}

void assign_base_offset(MutableByteSpan batch, std::uint64_t base_offset) noexcept {
    store_u64le(batch.data() + kBaseOffsetFieldOffset, base_offset);
    const std::uint32_t length = load_u32le(batch.data() + 4);
    const std::uint32_t crc =
        crc32c(ByteSpan(batch).subspan(kCrcCoverageStart, length - kCrcCoverageStart));
    store_u32le(batch.data() + kCrcFieldOffset, crc);
}

Result<Bytes> decompress_records(ByteSpan batch, const BatchHeader& header,
                                 std::uint32_t max_uncompressed_bytes, ErrorCode error_code) {
    if (batch.size() < header.batch_length) {
        return make_error(error_code, "batch truncated: {} of {} bytes", batch.size(),
                          header.batch_length);
    }
    ByteReader r(batch.subspan(kBatchHeaderSize, header.batch_length - kBatchHeaderSize),
                 error_code);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t uncompressed, r.u32());
    if (uncompressed > max_uncompressed_bytes) {
        const ErrorCode code =
            error_code == ErrorCode::corrupt_data ? error_code : ErrorCode::record_too_large;
        return make_error(code, "batch decompresses to {} bytes, limit {}", uncompressed,
                          max_uncompressed_bytes);
    }
    const ByteSpan frame = r.rest();
    const unsigned long long declared = ZSTD_getFrameContentSize(frame.data(), frame.size());
    if (declared == ZSTD_CONTENTSIZE_UNKNOWN || declared == ZSTD_CONTENTSIZE_ERROR
        || declared != uncompressed) {
        return make_error(error_code,
                          "compressed batch at offset {} does not hold one zstd frame of {} bytes",
                          header.base_offset, uncompressed);
    }
    const std::size_t frame_size = ZSTD_findFrameCompressedSize(frame.data(), frame.size());
    if (ZSTD_isError(frame_size) != 0U || frame_size != frame.size()) {
        return make_error(error_code, "compressed batch at offset {} has bytes after its frame",
                          header.base_offset);
    }
    Bytes out(uncompressed);
    const std::size_t produced =
        ZSTD_decompress(out.data(), out.size(), frame.data(), frame.size());
    if (ZSTD_isError(produced) != 0U || produced != uncompressed) {
        return make_error(
            error_code, "compressed batch at offset {} failed to decompress: {}",
            header.base_offset,
            ZSTD_isError(produced) != 0U ? ZSTD_getErrorName(produced) : "size mismatch");
    }
    return out;
}

RecordIterator::RecordIterator(ByteSpan batch, const BatchHeader& header, ErrorCode error_code,
                               std::uint32_t max_uncompressed_bytes) noexcept
    : batch_(batch.first(std::min<std::size_t>(batch.size(), header.batch_length))),
      header_(header),
      next_offset_(header.base_offset),
      remaining_(header.record_count),
      max_uncompressed_bytes_(max_uncompressed_bytes),
      error_code_(error_code) {}

Status RecordIterator::prepare() {
    if (header_.compression() == Compression::zstd) {
        RIVET_ASSIGN_OR_RETURN(
            decompressed_,
            decompress_records(batch_, header_, max_uncompressed_bytes_, error_code_));
        records_ = decompressed_;
    } else if (batch_.size() >= kBatchHeaderSize) {
        records_ = batch_.subspan(kBatchHeaderSize);
    } else {
        return make_error(error_code_, "batch truncated: {} bytes", batch_.size());
    }
    prepared_ = true;
    return {};
}

Result<std::optional<RecordView>> RecordIterator::next() {
    if (!prepared_) {
        RIVET_TRY(prepare());
    }
    if (remaining_ == 0) {
        if (position_ != records_.size()) {
            return make_error(error_code_, "{} bytes after the last record in batch",
                              records_.size() - position_);
        }
        return std::optional<RecordView>();
    }
    ByteReader r(records_, error_code_);
    RIVET_TRY(r.skip(position_));
    RIVET_ASSIGN_OR_RETURN(RecordView rec, parse_record(r, next_offset_, error_code_));
    position_ = r.position();
    ++next_offset_;
    --remaining_;
    return std::optional<RecordView>(std::move(rec));
}

}  // namespace rivet::record
