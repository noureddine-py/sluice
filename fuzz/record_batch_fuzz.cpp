// Record batch validation and iteration on arbitrary bytes
// (docs/contracts/storage-format.md, "Record batch").
//
// Checked properties for every batch validate_batch() accepts:
//   * the staged decoders agree with it (header, checksum);
//   * iteration yields exactly record_count records with contiguous offsets,
//     each within the limits;
//   * rebuilding the records with BatchBuilder under the same limits
//     reproduces the batch byte for byte, so encoder and validator agree on
//     every field;
//   * rewriting the base offset keeps the batch valid and moves every offset.

#include <cstdint>
#include <optional>
#include <vector>

#include "base/assert.hpp"
#include "record/batch_builder.hpp"
#include "record/batch_format.hpp"

namespace {

using namespace rivet;
using namespace rivet::record;

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const ByteSpan batch(reinterpret_cast<const std::byte*>(data), size);  // NOLINT: fuzzer ABI
    const BatchLimits limits{};

    // The staged decoders must not crash on any input either.
    const Result<BatchHeader> header =
        decode_batch_header(batch, limits.max_batch_bytes, ErrorCode::protocol_error);
    const Result<BatchHeader> validated = validate_batch(batch, limits, ErrorCode::protocol_error);
    if (!validated.ok()) {
        return 0;
    }
    RIVET_ASSERT(header.ok(), "a valid batch has a valid header");
    RIVET_ASSERT(header->batch_length == size, "the batch fills its declared length");
    RIVET_ASSERT(verify_batch_checksum(batch, *validated, ErrorCode::protocol_error).ok(),
                 "a valid batch has a valid checksum");

    BatchBuilder builder(limits);
    RecordIterator records(batch, *validated, ErrorCode::protocol_error);
    std::uint64_t expected_offset = validated->base_offset;
    for (;;) {
        const auto next = records.next();
        RIVET_ASSERT(next.ok(), "iterating a validated batch cannot fail");
        const std::optional<RecordView>& current = *next;
        if (!current) {
            break;
        }
        const RecordView& rec = *current;
        RIVET_ASSERT(rec.offset == expected_offset, "record offsets are contiguous");
        ++expected_offset;
        RIVET_ASSERT(check_record_limits(rec.key, std::span<const HeaderView>(rec.headers),
                                         rec.value.size(), limits)
                         .ok(),
                     "validated records respect the limits");
        std::vector<HeaderInput> headers;
        headers.reserve(rec.headers.size());
        for (const HeaderView& h : rec.headers) {
            headers.push_back({.name = h.name, .value = h.value});
        }
        RIVET_ASSERT(builder
                         .add({.key = rec.key,
                               .value = rec.value,
                               .headers = headers,
                               .timestamp_ms = rec.timestamp_ms})
                         .ok(),
                     "the builder accepts every record the validator accepted");
    }
    RIVET_ASSERT(expected_offset == validated->next_offset(), "record_count records");

    const Bytes rebuilt = builder.finish(validated->base_offset, validated->producer);
    RIVET_ASSERT(
        rebuilt.size() == size && std::equal(rebuilt.begin(), rebuilt.end(), batch.begin()),
        "rebuilding the records reproduces the batch");

    Bytes moved(batch.begin(), batch.end());
    assign_base_offset(moved, 0);
    const Result<BatchHeader> rebased = validate_batch(moved, limits, ErrorCode::protocol_error);
    RIVET_ASSERT(rebased.ok() && rebased->base_offset == 0
                     && rebased->record_count == validated->record_count,
                 "a rebased batch stays valid");
    return 0;
}
