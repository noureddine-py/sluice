#pragma once

// Record batch encoding (docs/contracts/storage-format.md, "Record batch").
//
// The same bytes are stored in segments and carried on the wire. Decoding is
// split into stages so each caller pays only for what it needs:
//   decode_batch_header()  - fixed header, structural checks, no checksum
//   verify_batch_checksum() - CRC over the whole batch
//   validate_batch()        - header + checksum + every record against limits
// RecordIterator walks the records of a batch that has been validated.

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "base/try.hpp"

namespace rivet::record {

inline constexpr std::uint32_t kBatchMagic = 0x31425652;  // "RVB1"
inline constexpr std::uint16_t kBatchFormatVersion = 1;
inline constexpr std::size_t kBatchHeaderSize = 64;

// Field positions within the batch header. Only the encoder and decoder in
// batch_format.cpp and the offset rewrite use these.
inline constexpr std::size_t kCrcFieldOffset = 8;
inline constexpr std::size_t kCrcCoverageStart = 12;
inline constexpr std::size_t kBaseOffsetFieldOffset = 16;

inline constexpr std::uint16_t kAttrCompressionMask = 0x0007;
inline constexpr std::uint16_t kAttrHasProducer = 0x0008;
inline constexpr std::uint16_t kKnownBatchAttributes = kAttrCompressionMask | kAttrHasProducer;
inline constexpr std::uint8_t kRecordAttrHasKey = 0x01;

enum class Compression : std::uint8_t { none = 0, zstd = 1 };

// Producer identity carried by batches from deduplicating producers.
struct ProducerInfo {
    std::uint64_t producer_id = 0;
    std::uint16_t producer_epoch = 0;
    std::uint32_t base_sequence = 0;

    friend bool operator==(const ProducerInfo&, const ProducerInfo&) = default;
};

struct BatchLimits {
    std::uint32_t max_batch_bytes = 4U << 20U;
    std::uint32_t max_records = 10'000;
    std::uint32_t max_value_bytes = 1U << 20U;
    std::uint32_t max_key_bytes = 4096;
    std::uint32_t max_headers = 32;
    std::uint32_t max_header_name_bytes = 256;
    std::uint32_t max_header_value_bytes = 4096;
    std::uint32_t max_metadata_bytes = 16U << 10U;
    // Size of a compressed batch's records once decompressed.
    std::uint32_t max_uncompressed_bytes = 16U << 20U;

    // Hard caps from the storage format; configuration cannot exceed them.
    static constexpr std::uint32_t kMaxBatchBytesCap = 64U << 20U;
    static constexpr std::uint32_t kMaxRecordsCap = 1'000'000;
    static constexpr std::uint32_t kMaxValueBytesCap = 16U << 20U;
    static constexpr std::uint32_t kMaxShortFieldCap = 0xFFFF;
    static constexpr std::uint32_t kMaxHeadersCap = 1024;
    static constexpr std::uint32_t kMaxMetadataBytesCap = 1U << 20U;
    static constexpr std::uint32_t kMaxUncompressedBytesCap = 64U << 20U;

    // Fails with invalid_argument naming the first limit above its cap or zero.
    [[nodiscard]] Status validate() const;
};

struct BatchHeader {
    std::uint32_t batch_length = 0;
    std::uint32_t crc = 0;
    std::uint16_t attributes = 0;
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;
    std::int64_t first_timestamp_ms = 0;
    std::int64_t max_timestamp_ms = 0;
    std::optional<ProducerInfo> producer;

    [[nodiscard]] Compression compression() const noexcept {
        return static_cast<Compression>(attributes & kAttrCompressionMask);
    }
    // One past the last offset in the batch. Callers must have checked that
    // base_offset + record_count does not overflow (decode_batch_header does).
    [[nodiscard]] std::uint64_t next_offset() const noexcept { return base_offset + record_count; }
    [[nodiscard]] std::uint64_t last_offset() const noexcept { return next_offset() - 1; }
};

// Checks one record's field sizes against `limits`, failing with
// record_too_large. Shared by the builder (HeaderInput) and the validator
// (HeaderView) so producers and the server enforce identical rules.
template <typename Header>
[[nodiscard]] Status check_record_limits(const std::optional<ByteSpan>& key,
                                         std::span<const Header> headers, std::size_t value_size,
                                         const BatchLimits& limits) {
    const auto too_large = [](std::string_view what, std::size_t size, std::uint32_t limit) {
        return make_error(ErrorCode::record_too_large, "{} is {} bytes, limit {}", what, size,
                          limit);
    };
    if (value_size > limits.max_value_bytes) {
        return too_large("value", value_size, limits.max_value_bytes);
    }
    std::size_t metadata = 0;
    if (key) {
        if (key->size() > limits.max_key_bytes) {
            return too_large("key", key->size(), limits.max_key_bytes);
        }
        metadata += key->size();
    }
    if (headers.size() > limits.max_headers) {
        return make_error(ErrorCode::record_too_large, "{} headers, limit {}", headers.size(),
                          limits.max_headers);
    }
    for (const Header& h : headers) {
        if (h.name.size() > limits.max_header_name_bytes) {
            return too_large("header name", h.name.size(), limits.max_header_name_bytes);
        }
        if (h.value.size() > limits.max_header_value_bytes) {
            return too_large("header value", h.value.size(), limits.max_header_value_bytes);
        }
        metadata += h.name.size() + h.value.size();
    }
    if (metadata > limits.max_metadata_bytes) {
        return too_large("key and headers", metadata, limits.max_metadata_bytes);
    }
    return {};
}

// Decodes and structurally validates the fixed header from the first
// kBatchHeaderSize bytes of `data` (more may follow). Checks magic, version,
// attributes, reserved fields, record count, offset overflow and
// `batch_length <= max_batch_bytes`. Does not verify the checksum. Errors use
// `error_code` (corrupt_data for storage, protocol_error for the wire), except
// that an unsupported version reports unsupported_format and a length that is
// within the format's hard cap but above `max_batch_bytes` reports
// record_too_large.
[[nodiscard]] Result<BatchHeader> decode_batch_header(ByteSpan data, std::uint32_t max_batch_bytes,
                                                      ErrorCode error_code);

// Verifies the CRC of a complete batch whose header was decoded from it.
[[nodiscard]] Status verify_batch_checksum(ByteSpan batch, const BatchHeader& header,
                                           ErrorCode error_code);

// Full validation: header, exact length, checksum, and every record within
// `limits`. Returns the decoded header.
[[nodiscard]] Result<BatchHeader> validate_batch(ByteSpan batch, const BatchLimits& limits,
                                                 ErrorCode error_code);

// Decompresses the records of a compressed batch whose checksum has been
// verified (storage-format.md, "Compressed batches"). The declared
// uncompressed length is checked against `max_uncompressed_bytes` before
// anything is allocated, and the frame must declare and produce exactly that
// many bytes and fill the batch.
[[nodiscard]] Result<Bytes> decompress_records(ByteSpan batch, const BatchHeader& header,
                                               std::uint32_t max_uncompressed_bytes,
                                               ErrorCode error_code);

// Rewrites base_offset in an encoded batch and recomputes its checksum. The
// batch must have been validated.
void assign_base_offset(MutableByteSpan batch, std::uint64_t base_offset) noexcept;

struct HeaderView {
    std::string_view name;
    ByteSpan value;
};

// A decoded record. Every view aliases the batch buffer it was read from.
struct RecordView {
    std::uint64_t offset = 0;
    std::int64_t timestamp_ms = 0;
    std::optional<ByteSpan> key;
    std::vector<HeaderView> headers;
    ByteSpan value;
};

// Iterates the records of a batch, decompressing it first if needed.
// Lifetime: the views returned alias the batch (uncompressed batches) or the
// iterator's own buffer (compressed ones), so both the batch and the iterator
// must outlive them. Decoding is bounds-checked even for validated batches, so
// a corrupt batch yields an error rather than undefined behaviour.
class RecordIterator {
  public:
    RecordIterator(
        ByteSpan batch, const BatchHeader& header, ErrorCode error_code = ErrorCode::corrupt_data,
        std::uint32_t max_uncompressed_bytes = BatchLimits::kMaxUncompressedBytesCap) noexcept;
    RecordIterator(const RecordIterator&) = delete;
    RecordIterator& operator=(const RecordIterator&) = delete;
    RecordIterator(RecordIterator&&) noexcept = default;
    RecordIterator& operator=(RecordIterator&&) noexcept = default;
    ~RecordIterator() = default;

    // The next record, std::nullopt after the last one, or an error.
    [[nodiscard]] Result<std::optional<RecordView>> next();

  private:
    [[nodiscard]] Status prepare();

    ByteSpan batch_;
    BatchHeader header_;
    std::uint64_t next_offset_;
    std::uint32_t remaining_;
    std::uint32_t max_uncompressed_bytes_;
    ErrorCode error_code_;
    bool prepared_ = false;
    Bytes decompressed_;
    ByteSpan records_;
    std::size_t position_ = 0;
};

}  // namespace rivet::record
