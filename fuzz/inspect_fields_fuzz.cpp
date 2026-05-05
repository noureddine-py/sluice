// The field readers behind rivet-admin inspect on arbitrary bytes
// (src/operations/inspect_fields.hpp). They are the only decoding the
// inspector does of its own, and they run on files that are damaged by
// definition.
//
// Input: one selector byte (segment header, index, checkpoint, repair
// intent, snapshot header), then the file. Checked properties:
//   * reading never goes past the input: a stop lies inside it, element
//     counts never exceed what fits, listings never exceed the limit;
//   * whenever the authoritative decoder accepts the file, the reader read
//     all of it without stopping, its computed checksums equal the stored
//     ones, and every field equals what the decoder produced;
//   * escaping never grows a byte past four characters.

#include <cstdint>

#include "base/assert.hpp"
#include "base/bytes.hpp"
#include "catalog/metadata_codec.hpp"
#include "operations/inspect_fields.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment_format.hpp"

namespace {

using namespace rivet;
using namespace rivet::operations;

constexpr std::size_t kLimit = 16;
constexpr std::size_t kAll = 1U << 20U;

void check_stop(const std::optional<DecodeStop>& stop, std::size_t size) {
    if (stop) {
        RIVET_ASSERT(stop->position <= size, "a stop lies inside the input");
        RIVET_ASSERT(!stop->reason.empty(), "a stop says why");
    }
}

void segment_header(ByteSpan file) {
    const SegmentHeaderFields f = read_segment_header_fields(file);
    check_stop(f.stop, file.size());
    const Result<storage::SegmentHeader> h = storage::decode_segment_header(file, "fuzz");
    if (h.ok()) {
        RIVET_ASSERT(f.complete && !f.stop, "an accepted header is read whole");
        RIVET_ASSERT(f.stored_crc == f.computed_crc, "an accepted header's checksum matches");
        RIVET_ASSERT(
            f.base_offset == h->base_offset && f.created_ms == h->created_ms && f.flags == h->flags,
            "fields equal the decoder's");
    }
}

void index_file(ByteSpan file) {
    const IndexFields f = read_index_fields(file, kLimit);
    check_stop(f.stop, file.size());
    RIVET_ASSERT(f.entries.size() <= kLimit && f.entries.size() <= f.entries_present,
                 "the listing is bounded");
    RIVET_ASSERT(f.entries_present <= f.entry_count, "no more entries than declared");
    if (!f.header_complete) {
        return;
    }
    const Result<storage::OffsetIndex> decoded = storage::OffsetIndex::decode(
        file, f.base_offset, f.segment_size, storage::kDefaultIndexIntervalBytes);
    if (!decoded.ok()) {
        return;
    }
    const IndexFields all = read_index_fields(file, kAll);
    RIVET_ASSERT(!all.stop && all.trailing_bytes == 0, "an accepted index is read whole");
    RIVET_ASSERT(all.stored_header_crc == all.computed_header_crc
                     && all.stored_entries_crc == all.computed_entries_crc,
                 "an accepted index's checksums match");
    RIVET_ASSERT(!all.first_non_monotonic, "accepted entries are monotonic");
    const auto& entries = decoded->entries();
    RIVET_ASSERT(all.entries.size() == entries.size(), "every entry is read");
    for (std::size_t i = 0; i < entries.size(); ++i) {
        RIVET_ASSERT(all.entries[i].relative_offset == entries[i].relative_offset
                         && all.entries[i].position == entries[i].position
                         && all.entries[i].max_timestamp_ms == entries[i].max_timestamp_ms,
                     "entries equal the decoder's");
    }
}

void checkpoint_file(ByteSpan file) {
    const CheckpointFields f = read_checkpoint_fields(file, kLimit);
    check_stop(f.stop, file.size());
    RIVET_ASSERT(f.entries.size() <= kLimit && f.producers.size() <= kLimit,
                 "the listing is bounded");
    RIVET_ASSERT(f.entries_present <= f.entry_count && f.producers_present <= f.producer_count,
                 "no more elements than declared");
    if (!f.header_complete) {
        return;
    }
    const Result<storage::RecoveryCheckpoint> decoded =
        storage::decode_recovery_checkpoint(file, f.base_offset);
    if (!decoded.ok()) {
        return;
    }
    const CheckpointFields all = read_checkpoint_fields(file, kAll);
    RIVET_ASSERT(!all.stop && all.trailing_bytes == 0 && all.crc_present,
                 "an accepted checkpoint is read whole");
    RIVET_ASSERT(all.stored_crc == all.computed_crc, "an accepted checkpoint's checksum matches");
    RIVET_ASSERT(all.durable_size == decoded->durable_size
                     && all.next_offset == decoded->next_offset
                     && all.entries.size() == decoded->index.size()
                     && all.producers.size() == decoded->producers.size(),
                 "fields equal the decoder's");
    for (std::size_t i = 0; i < decoded->producers.size(); ++i) {
        const storage::ProducerBatch& p = decoded->producers[i];
        RIVET_ASSERT(all.producers[i].producer_id == p.producer.producer_id
                         && all.producers[i].base_offset == p.base_offset
                         && all.producers[i].record_count == p.record_count,
                     "producer batches equal the decoder's");
    }
}

void repair_intent(ByteSpan file) {
    const RepairIntentFields f = read_repair_intent_fields(file, kLimit);
    check_stop(f.stop, file.size());
    RIVET_ASSERT(f.steps.size() <= kLimit && f.steps_present <= f.step_count,
                 "the listing is bounded");
    const Result<storage::RepairIntent> decoded = storage::decode_repair_intent(file);
    if (!decoded.ok()) {
        return;
    }
    const RepairIntentFields all = read_repair_intent_fields(file, kAll);
    RIVET_ASSERT(!all.stop && all.trailing_bytes == 0 && all.crc_present,
                 "an accepted intent is read whole");
    RIVET_ASSERT(all.stored_crc == all.computed_crc, "an accepted intent's checksum matches");
    RIVET_ASSERT(all.steps.size() == decoded->steps.size(), "every step is read");
    for (std::size_t i = 0; i < decoded->steps.size(); ++i) {
        const storage::RepairStep& s = decoded->steps[i];
        RIVET_ASSERT(all.steps[i].action == static_cast<std::uint8_t>(s.action)
                         && all.steps[i].source == s.source && all.steps[i].target == s.target
                         && all.steps[i].begin == s.bytes.begin && all.steps[i].end == s.bytes.end
                         && all.steps[i].crc == s.crc,
                     "steps equal the decoder's");
    }
}

void snapshot_header(ByteSpan file) {
    const SnapshotHeaderFields f = read_snapshot_header_fields(file);
    check_stop(f.stop, file.size());
    RIVET_ASSERT(f.payload_present <= f.payload_length, "no more payload than declared");
    const Result<catalog::Snapshot> decoded = catalog::decode_snapshot(file);
    if (decoded.ok()) {
        RIVET_ASSERT(f.complete && !f.stop && f.trailing_bytes == 0,
                     "an accepted snapshot is read whole");
        RIVET_ASSERT(f.stored_payload_crc == f.computed_payload_crc,
                     "an accepted snapshot's checksum matches");
        RIVET_ASSERT(f.applied_offset == decoded->applied_offset, "fields equal the decoder's");
    }
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size < 1) {
        return 0;
    }
    const auto* bytes = reinterpret_cast<const std::byte*>(data);  // NOLINT: fuzzer ABI
    const ByteSpan file(bytes + 1, size - 1);
    switch (data[0] % 5) {
        case 0:
            segment_header(file);
            break;
        case 1:
            index_file(file);
            break;
        case 2:
            checkpoint_file(file);
            break;
        case 3:
            repair_intent(file);
            break;
        default:
            snapshot_header(file);
            break;
    }
    const std::string escaped = escape_bytes(file, kLimit);
    RIVET_ASSERT(escaped.size() <= 4 * kLimit + 3, "escaping is bounded");
    return 0;
}
