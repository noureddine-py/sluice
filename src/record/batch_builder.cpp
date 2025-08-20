#include "record/batch_builder.hpp"

#include <algorithm>

#include "base/assert.hpp"
#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::record {

BatchBuilder::BatchBuilder(const BatchLimits& limits) : limits_(limits) {
    RIVET_ASSERT(limits_.validate().ok(), "BatchBuilder requires valid limits");
    reset();
}

void BatchBuilder::reset() {
    buffer_.clear();
    buffer_.resize(kBatchHeaderSize);
    record_count_ = 0;
    first_timestamp_ms_ = 0;
    max_timestamp_ms_ = 0;
}

Status BatchBuilder::add(const RecordInput& record) {
    RIVET_TRY(check_record_limits(record.key, record.headers, record.value.size(), limits_));

    // All sizes are bounded by limits far below 2^32, so this sum cannot
    // overflow the u32 record length.
    std::size_t body = 1 + 8 + 2 + 4 + record.value.size();
    if (record.key) {
        body += 2 + record.key->size();
    }
    for (const HeaderInput& h : record.headers) {
        body += 4 + h.name.size() + h.value.size();
    }
    const std::size_t encoded = 4 + body;
    if (kBatchHeaderSize + encoded > limits_.max_batch_bytes) {
        return make_error(ErrorCode::record_too_large,
                          "encoded record is {} bytes, batch limit {} leaves room for {}", encoded,
                          limits_.max_batch_bytes, limits_.max_batch_bytes - kBatchHeaderSize);
    }
    if (record_count_ >= limits_.max_records
        || buffer_.size() + encoded > limits_.max_batch_bytes) {
        return make_error(ErrorCode::resource_exhausted, "batch is full ({} records, {} bytes)",
                          record_count_, buffer_.size());
    }

    ByteWriter w(buffer_);
    w.u32(static_cast<std::uint32_t>(body));
    w.u8(record.key ? kRecordAttrHasKey : 0);
    w.i64(record.timestamp_ms);
    if (record.key) {
        w.string16(as_string_view(*record.key));
    }
    w.u16(static_cast<std::uint16_t>(record.headers.size()));
    for (const HeaderInput& h : record.headers) {
        w.string16(h.name);
        w.string16(as_string_view(h.value));
    }
    w.bytes32(record.value);

    if (record_count_ == 0) {
        first_timestamp_ms_ = record.timestamp_ms;
        max_timestamp_ms_ = record.timestamp_ms;
    } else {
        max_timestamp_ms_ = std::max(max_timestamp_ms_, record.timestamp_ms);
    }
    ++record_count_;
    return {};
}

Bytes BatchBuilder::finish(std::uint64_t base_offset, const std::optional<ProducerInfo>& producer) {
    RIVET_ASSERT(record_count_ > 0, "cannot finish an empty batch");
    Bytes header;
    header.reserve(kBatchHeaderSize);
    ByteWriter w(header);
    w.u32(kBatchMagic);
    w.u32(static_cast<std::uint32_t>(buffer_.size()));
    w.u32(0);  // crc, filled below
    w.u16(kBatchFormatVersion);
    w.u16(producer ? kAttrHasProducer : 0);
    w.u64(base_offset);
    w.u32(record_count_);
    w.u32(0);
    w.i64(first_timestamp_ms_);
    w.i64(max_timestamp_ms_);
    const ProducerInfo p = producer.value_or(ProducerInfo{});
    w.u64(p.producer_id);
    w.u16(p.producer_epoch);
    w.u16(0);
    w.u32(p.base_sequence);
    RIVET_ASSERT(header.size() == kBatchHeaderSize, "batch header layout");

    std::copy(header.begin(), header.end(), buffer_.begin());
    const std::uint32_t crc =
        crc32c(ByteSpan(buffer_).subspan(kCrcCoverageStart, buffer_.size() - kCrcCoverageStart));
    store_u32le(buffer_.data() + kCrcFieldOffset, crc);

    Bytes out = std::move(buffer_);
    reset();
    return out;
}

}  // namespace rivet::record
