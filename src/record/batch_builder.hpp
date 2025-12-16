#pragma once

// Accumulates records into one encoded batch, enforcing BatchLimits as each
// record is added so that a batch which has been built is always acceptable to
// a server configured with the same (or larger) limits.

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "record/batch_format.hpp"

namespace rivet::record {

struct HeaderInput {
    std::string_view name;
    ByteSpan value;
};

// A record to append. All views must stay valid for the duration of add().
struct RecordInput {
    std::optional<ByteSpan> key{};
    ByteSpan value{};
    std::span<const HeaderInput> headers{};
    std::int64_t timestamp_ms = 0;
};

class BatchBuilder {
  public:
    // `limits` must satisfy BatchLimits::validate().
    // With Compression::zstd, finish() compresses the records and keeps the
    // compressed form only if it is smaller (storage-format.md, "Compressed
    // batches"). Limits apply to the uncompressed size, which bounds both.
    explicit BatchBuilder(const BatchLimits& limits, Compression compression = Compression::none,
                          int compression_level = 3);

    // Appends one record. On failure the builder is unchanged:
    // record_too_large if the record alone violates a limit, resource_exhausted
    // if it is acceptable but the batch has no room left for it.
    [[nodiscard]] Status add(const RecordInput& record);

    [[nodiscard]] bool empty() const noexcept { return record_count_ == 0; }
    [[nodiscard]] std::uint32_t record_count() const noexcept { return record_count_; }
    // Encoded size the batch would have if finished now.
    [[nodiscard]] std::size_t encoded_size() const noexcept { return buffer_.size(); }

    // Produces the encoded batch and resets the builder. Precondition: !empty().
    [[nodiscard]] Bytes finish(std::uint64_t base_offset = 0,
                               const std::optional<ProducerInfo>& producer = std::nullopt);

  private:
    void reset();

    [[nodiscard]] Bytes compress_records(std::uint64_t base_offset,
                                         const std::optional<ProducerInfo>& producer) const;
    void write_header(Bytes& out, std::uint32_t batch_length, std::uint16_t attributes,
                      std::uint64_t base_offset, const std::optional<ProducerInfo>& producer) const;

    BatchLimits limits_;
    Compression compression_;
    int compression_level_;
    Bytes buffer_;
    std::uint32_t record_count_ = 0;
    std::int64_t first_timestamp_ms_ = 0;
    std::int64_t max_timestamp_ms_ = 0;
};

}  // namespace rivet::record
