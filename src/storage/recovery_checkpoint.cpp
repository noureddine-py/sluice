#include "storage/recovery_checkpoint.hpp"

#include <algorithm>
#include <charconv>
#include <format>

#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::storage {
namespace {

constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;
constexpr std::string_view kSuffix = ".ckp";
// Bounds that no valid checkpoint reaches, so a damaged count cannot make
// decoding allocate without limit before the checksum is known to match.
constexpr std::uint32_t kMaxEntries = 1U << 22U;
constexpr std::uint32_t kMaxProducers = 1U << 22U;

}  // namespace

std::string checkpoint_file_name(std::uint64_t base_offset) {
    return std::format("{:020}{}", base_offset, kSuffix);
}

std::optional<std::uint64_t> parse_checkpoint_file_name(std::string_view name) {
    if (name.size() != 20 + kSuffix.size() || !name.ends_with(kSuffix)) {
        return std::nullopt;
    }
    const std::string_view digits = name.substr(0, 20);
    if (!std::all_of(digits.begin(), digits.end(), [](char c) { return c >= '0' && c <= '9'; })) {
        return std::nullopt;
    }
    std::uint64_t value = 0;
    const auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), value);
    if (ec != std::errc() || ptr != digits.data() + digits.size()) {
        return std::nullopt;
    }
    return value;
}

Bytes encode_recovery_checkpoint(const RecoveryCheckpoint& c) {
    Bytes out;
    out.reserve(48 + c.index.size() * kIndexEntrySize + c.producers.size() * 26);
    ByteWriter w(out);
    w.u32(kCheckpointMagic);
    w.u16(kCheckpointVersion);
    w.u16(0);
    w.u64(c.base_offset);
    w.u64(c.durable_size);
    w.u64(c.next_offset);
    w.u32(static_cast<std::uint32_t>(c.index.size()));
    for (const IndexEntry& e : c.index) {
        w.u32(e.relative_offset);
        w.u32(e.position);
        w.i64(e.max_timestamp_ms);
    }
    w.u32(static_cast<std::uint32_t>(c.producers.size()));
    for (const ProducerBatch& p : c.producers) {
        w.u64(p.producer.producer_id);
        w.u16(p.producer.producer_epoch);
        w.u32(p.producer.base_sequence);
        w.u64(p.base_offset);
        w.u32(p.record_count);
    }
    w.u32(crc32c(out));
    return out;
}

Result<RecoveryCheckpoint> decode_recovery_checkpoint(ByteSpan data, std::uint64_t expected_base) {
    if (data.size() < 4) {
        return make_error(kCorrupt, "recovery checkpoint is {} bytes", data.size());
    }
    const ByteSpan body = data.first(data.size() - 4);
    ByteReader tail(data.subspan(data.size() - 4), kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, tail.u32());
    if (crc32c(body) != crc) {
        return make_error(kCorrupt, "recovery checkpoint checksum mismatch");
    }
    ByteReader r(body, kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t magic, r.u32());
    if (magic != kCheckpointMagic) {
        return make_error(kCorrupt, "bad recovery checkpoint magic {:#010x}", magic);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, r.u16());
    if (version != kCheckpointVersion) {
        return make_error(ErrorCode::unsupported_format,
                          "unsupported recovery checkpoint version {}", version);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t flags, r.u16());
    if (flags != 0) {
        return make_error(kCorrupt, "recovery checkpoint flags {:#06x} not zero", flags);
    }
    RecoveryCheckpoint c;
    RIVET_ASSIGN_OR_RETURN(c.base_offset, r.u64());
    RIVET_ASSIGN_OR_RETURN(c.durable_size, r.u64());
    RIVET_ASSIGN_OR_RETURN(c.next_offset, r.u64());
    if (c.base_offset != expected_base) {
        return make_error(kCorrupt, "recovery checkpoint is for segment {}, not {}", c.base_offset,
                          expected_base);
    }
    if (c.durable_size < kSegmentHeaderSize || c.durable_size > 0xFFFFFFFFULL) {
        return make_error(kCorrupt, "recovery checkpoint durable size {} is invalid",
                          c.durable_size);
    }
    if (c.next_offset < c.base_offset || c.next_offset - c.base_offset > 0xFFFFFFFFULL) {
        return make_error(kCorrupt, "recovery checkpoint next offset {} is outside segment {}",
                          c.next_offset, c.base_offset);
    }
    if ((c.durable_size == kSegmentHeaderSize) != (c.next_offset == c.base_offset)) {
        return make_error(kCorrupt,
                          "recovery checkpoint covers {} bytes but offsets up to {} of segment {}",
                          c.durable_size, c.next_offset, c.base_offset);
    }

    RIVET_ASSIGN_OR_RETURN(const std::uint32_t entries, r.u32());
    if (entries > kMaxEntries || r.remaining() < std::uint64_t{entries} * kIndexEntrySize) {
        return make_error(kCorrupt, "recovery checkpoint declares {} index entries", entries);
    }
    c.index.reserve(entries);
    for (std::uint32_t i = 0; i < entries; ++i) {
        IndexEntry e;
        RIVET_ASSIGN_OR_RETURN(e.relative_offset, r.u32());
        RIVET_ASSIGN_OR_RETURN(e.position, r.u32());
        RIVET_ASSIGN_OR_RETURN(e.max_timestamp_ms, r.i64());
        if (e.position < kSegmentHeaderSize || e.position >= c.durable_size
            || c.base_offset + e.relative_offset >= c.next_offset) {
            return make_error(kCorrupt, "recovery checkpoint index entry {} is outside its prefix",
                              i);
        }
        if (!c.index.empty()) {
            const IndexEntry& prev = c.index.back();
            if (e.relative_offset <= prev.relative_offset || e.position <= prev.position
                || e.max_timestamp_ms < prev.max_timestamp_ms) {
                return make_error(kCorrupt, "recovery checkpoint index entry {} is not monotonic",
                                  i);
            }
        }
        c.index.push_back(e);
    }
    if (c.durable_size > kSegmentHeaderSize
        && (c.index.empty() || c.index.front().position != kSegmentHeaderSize
            || c.index.front().relative_offset != 0)) {
        return make_error(kCorrupt, "recovery checkpoint does not index the segment's first batch");
    }

    RIVET_ASSIGN_OR_RETURN(const std::uint32_t producers, r.u32());
    if (producers > kMaxProducers || r.remaining() < std::uint64_t{producers} * 26) {
        return make_error(kCorrupt, "recovery checkpoint declares {} producer batches", producers);
    }
    c.producers.reserve(producers);
    for (std::uint32_t i = 0; i < producers; ++i) {
        ProducerBatch p;
        RIVET_ASSIGN_OR_RETURN(p.producer.producer_id, r.u64());
        RIVET_ASSIGN_OR_RETURN(p.producer.producer_epoch, r.u16());
        RIVET_ASSIGN_OR_RETURN(p.producer.base_sequence, r.u32());
        RIVET_ASSIGN_OR_RETURN(p.base_offset, r.u64());
        RIVET_ASSIGN_OR_RETURN(p.record_count, r.u32());
        if (p.record_count == 0 || p.base_offset < c.base_offset || p.base_offset >= c.next_offset
            || c.next_offset - p.base_offset < p.record_count) {
            return make_error(kCorrupt,
                              "recovery checkpoint producer batch {} is outside its prefix", i);
        }
        if (!c.producers.empty() && p.base_offset <= c.producers.back().base_offset) {
            return make_error(kCorrupt,
                              "recovery checkpoint producer batches are not in offset order");
        }
        c.producers.push_back(p);
    }
    if (r.remaining() != 0) {
        return make_error(kCorrupt, "recovery checkpoint has {} trailing bytes", r.remaining());
    }
    return c;
}

}  // namespace rivet::storage
