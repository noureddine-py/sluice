#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "base/bytes.hpp"
#include "record/batch_format.hpp"

namespace rivet::test {

// Encodes a batch with one record per value. Record i gets timestamp
// `first_timestamp_ms + i`.
[[nodiscard]] Bytes make_batch(std::uint64_t base_offset, const std::vector<std::string>& values,
                               std::int64_t first_timestamp_ms = 1'000);

// A batch of `count` records whose values are "<prefix>-<base+i>".
[[nodiscard]] Bytes make_numbered_batch(std::uint64_t base_offset, std::uint32_t count,
                                        const std::string& prefix = "value",
                                        std::int64_t first_timestamp_ms = 1'000);

[[nodiscard]] record::BatchHeader header_of(ByteSpan batch);

// Decodes every record value in a sequence of concatenated batches.
[[nodiscard]] std::vector<std::string> values_in(ByteSpan batches);

// Decodes every record offset in a sequence of concatenated batches.
[[nodiscard]] std::vector<std::uint64_t> offsets_in(ByteSpan batches);

}  // namespace rivet::test
