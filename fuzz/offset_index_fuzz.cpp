// Offset index decoding on arbitrary bytes
// (docs/contracts/storage-format.md, "Index file").
//
// Input: u64 base offset, u32 segment size and one interval selector byte
// (little-endian, 13 bytes), then the index file. Checked properties for
// every index OffsetIndex::decode() accepts:
//   * entries strictly increase in offset and position and lie inside the
//     segment;
//   * floor() of each entry's offset finds that entry, and nothing precedes
//     the first entry;
//   * re-encoding for the same segment size decodes to the same entries.

#include <array>
#include <cstdint>

#include "base/assert.hpp"
#include "base/bytes.hpp"
#include "storage/offset_index.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    using namespace rivet;
    using namespace rivet::storage;
    constexpr std::size_t kPrefix = 13;
    constexpr std::array<std::uint32_t, 4> kIntervals{1, 256, kDefaultIndexIntervalBytes,
                                                      1U << 20U};
    if (size < kPrefix) {
        return 0;
    }
    const auto* bytes = reinterpret_cast<const std::byte*>(data);  // NOLINT: fuzzer ABI
    const std::uint64_t base_offset = load_u64le(bytes);
    const std::uint32_t segment_size = load_u32le(bytes + 8);
    const std::uint32_t interval = kIntervals[data[12] % kIntervals.size()];
    const ByteSpan file(bytes + kPrefix, size - kPrefix);

    const Result<OffsetIndex> index =
        OffsetIndex::decode(file, base_offset, segment_size, interval);
    if (!index.ok()) {
        return 0;
    }
    const auto& entries = index->entries();
    for (std::size_t i = 0; i < entries.size(); ++i) {
        RIVET_ASSERT(entries[i].position < segment_size, "entries lie inside the segment");
        if (i > 0) {
            RIVET_ASSERT(entries[i].relative_offset > entries[i - 1].relative_offset,
                         "offsets increase");
            RIVET_ASSERT(entries[i].position > entries[i - 1].position, "positions increase");
        }
        const auto found = index->floor(base_offset + entries[i].relative_offset);
        RIVET_ASSERT(found && *found == entries[i], "floor finds the entry at its offset");
    }
    if (!entries.empty() && base_offset + entries.front().relative_offset > 0) {
        RIVET_ASSERT(!index->floor(base_offset + entries.front().relative_offset - 1),
                     "nothing precedes the first entry");
    }
    RIVET_ASSERT(index->scan_start_for_timestamp(0).has_value() == !entries.empty(),
                 "a timestamp scan starts somewhere unless the index is empty");

    const Bytes encoded = index->encode(segment_size);
    const Result<OffsetIndex> again =
        OffsetIndex::decode(encoded, base_offset, segment_size, interval);
    RIVET_ASSERT(again.ok() && again->entries() == entries, "re-encoding preserves the entries");
    return 0;
}
