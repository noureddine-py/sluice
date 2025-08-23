#include "support/batches.hpp"

#include <stdexcept>

#include <gtest/gtest.h>

#include "record/batch_builder.hpp"

namespace rivet::test {
namespace {

record::BatchLimits permissive_limits() {
    record::BatchLimits l;
    l.max_batch_bytes = record::BatchLimits::kMaxBatchBytesCap;
    l.max_records = record::BatchLimits::kMaxRecordsCap;
    l.max_value_bytes = record::BatchLimits::kMaxValueBytesCap;
    return l;
}

// Validates each concatenated batch in full and calls fn for every record.
template <typename Fn>
void for_each_record(ByteSpan batches, Fn&& fn) {
    std::size_t pos = 0;
    while (pos < batches.size()) {
        const ByteSpan rest = batches.subspan(pos);
        const std::uint32_t length = header_of(rest).batch_length;
        const ByteSpan one = rest.first(length);
        const auto h = record::validate_batch(one, permissive_limits(), ErrorCode::corrupt_data);
        if (!h.ok()) {
            throw std::runtime_error("invalid batch in test data: " + h.error().to_string());
        }
        record::RecordIterator it(one, *h);
        while (auto rec = it.next().value()) {
            fn(*rec);
        }
        pos += length;
    }
}

}  // namespace

Bytes make_batch(std::uint64_t base_offset, const std::vector<std::string>& values,
                 std::int64_t first_timestamp_ms) {
    record::BatchBuilder builder{record::BatchLimits{}};
    std::int64_t ts = first_timestamp_ms;
    for (const std::string& v : values) {
        const Status s = builder.add({.value = as_bytes(v), .timestamp_ms = ts++});
        if (!s.ok()) {
            throw std::runtime_error("make_batch: " + s.error().to_string());
        }
    }
    return builder.finish(base_offset);
}

Bytes make_numbered_batch(std::uint64_t base_offset, std::uint32_t count, const std::string& prefix,
                          std::int64_t first_timestamp_ms) {
    std::vector<std::string> values;
    values.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        values.push_back(prefix + "-" + std::to_string(base_offset + i));
    }
    return make_batch(base_offset, values, first_timestamp_ms);
}

record::BatchHeader header_of(ByteSpan batch) {
    return record::decode_batch_header(batch, record::BatchLimits::kMaxBatchBytesCap,
                                       ErrorCode::corrupt_data)
        .value();
}

std::vector<std::string> values_in(ByteSpan batches) {
    std::vector<std::string> out;
    for_each_record(batches,
                    [&](const record::RecordView& r) { out.push_back(to_string(r.value)); });
    return out;
}

std::vector<std::uint64_t> offsets_in(ByteSpan batches) {
    std::vector<std::uint64_t> out;
    for_each_record(batches, [&](const record::RecordView& r) { out.push_back(r.offset); });
    return out;
}

}  // namespace rivet::test
