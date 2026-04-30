#include "operations/inspect_fields.hpp"

#include <algorithm>
#include <format>
#include <string_view>
#include <type_traits>

#include "base/crc32c.hpp"

namespace rivet::operations {
namespace {

constexpr std::size_t kSegmentHeaderBytes = 32;
constexpr std::size_t kSegmentCrcCoverage = 28;
constexpr std::size_t kIndexHeaderBytes = 32;
constexpr std::size_t kIndexEntryBytes = 16;
constexpr std::size_t kProducerBatchBytes = 26;
constexpr std::size_t kRepairStepBytes = 56;

// A little-endian cursor that remembers where and why it first had to stop.
class Cursor {
  public:
    explicit Cursor(ByteSpan data) noexcept : data_(data) {}

    template <typename T>
    bool read(T& out, std::string_view field) {
        static_assert(std::is_integral_v<T>);
        if (stop_) {
            return false;
        }
        if (remaining() < sizeof(T)) {
            fail(std::format("the file ends at byte {}: {} needs {} bytes at byte {}", data_.size(),
                             field, sizeof(T), position_));
            return false;
        }
        std::uint64_t v = 0;
        for (std::size_t i = 0; i < sizeof(T); ++i) {
            v |= std::uint64_t{std::to_integer<std::uint8_t>(data_[position_ + i])} << (8U * i);
        }
        if constexpr (std::is_same_v<T, std::uint64_t>) {
            out = v;
        } else {
            out = static_cast<T>(v);
        }
        position_ += sizeof(T);
        return true;
    }

    bool skip(std::size_t n, std::string_view what) {
        if (stop_) {
            return false;
        }
        if (remaining() < n) {
            fail(std::format("the file ends at byte {}: {} needs {} bytes at byte {}", data_.size(),
                             what, n, position_));
            return false;
        }
        position_ += n;
        return true;
    }

    void fail(std::string reason) {
        if (!stop_) {
            stop_ = DecodeStop{.position = position_, .reason = std::move(reason)};
        }
    }

    [[nodiscard]] std::size_t position() const noexcept { return position_; }
    [[nodiscard]] std::size_t remaining() const noexcept { return data_.size() - position_; }
    [[nodiscard]] const std::optional<DecodeStop>& stop() const noexcept { return stop_; }

  private:
    ByteSpan data_;
    std::size_t position_ = 0;
    std::optional<DecodeStop> stop_;
};

std::uint32_t crc_of(ByteSpan data, std::size_t begin, std::size_t end) {
    return crc32c(data.subspan(begin, end - begin));
}

// Reads `count` fixed-size elements of `element_bytes` with `read_one`,
// keeping the first `limit`. Returns how many whole elements were present.
template <typename T, typename ReadOne>
std::uint64_t read_elements(Cursor& c, std::uint64_t count, std::size_t element_bytes,
                            std::size_t limit, std::string_view what, std::vector<T>& kept,
                            ReadOne read_one) {
    const std::uint64_t whole = std::min<std::uint64_t>(count, c.remaining() / element_bytes);
    kept.reserve(static_cast<std::size_t>(std::min<std::uint64_t>(whole, limit)));
    for (std::uint64_t i = 0; i < whole; ++i) {
        T element{};
        read_one(element);
        if (kept.size() < limit) {
            kept.push_back(element);
        }
    }
    if (whole < count) {
        c.fail(std::format("{} {} of {} needs {} bytes at byte {}, but only {} remain", what, whole,
                           count, element_bytes, c.position(), c.remaining()));
    }
    return whole;
}

// `index` if `entry` does not strictly increase on `previous` in offset and
// position; remembers `entry` as the new previous.
std::optional<std::uint64_t> check_monotonic(const IndexEntryFields& entry, std::uint64_t index,
                                             std::optional<IndexEntryFields>& previous) {
    std::optional<std::uint64_t> out;
    if (previous
        && (entry.relative_offset <= previous->relative_offset
            || entry.position <= previous->position)) {
        out = index;
    }
    previous = entry;
    return out;
}

}  // namespace

SegmentHeaderFields read_segment_header_fields(ByteSpan data) {
    SegmentHeaderFields f;
    Cursor c(data);
    c.read(f.magic, "magic");
    c.read(f.version, "format_version");
    c.read(f.flags, "flags");
    c.read(f.base_offset, "base_offset");
    c.read(f.created_ms, "created_ms");
    c.read(f.reserved, "reserved");
    if (data.size() >= kSegmentCrcCoverage) {
        f.computed_crc = crc_of(data, 0, kSegmentCrcCoverage);
    }
    c.read(f.stored_crc, "header_crc");
    f.complete = c.position() == kSegmentHeaderBytes && !c.stop();
    f.stop = c.stop();
    return f;
}

IndexFields read_index_fields(ByteSpan data, std::size_t limit) {
    IndexFields f;
    Cursor c(data);
    c.read(f.magic, "magic");
    c.read(f.version, "format_version");
    c.read(f.flags, "flags");
    c.read(f.base_offset, "base_offset");
    c.read(f.entry_count, "entry_count");
    c.read(f.segment_size, "segment_size");
    c.read(f.stored_entries_crc, "entries_crc");
    if (data.size() >= kSegmentCrcCoverage) {
        f.computed_header_crc = crc_of(data, 0, kSegmentCrcCoverage);
    }
    c.read(f.stored_header_crc, "header_crc");
    if (c.stop()) {
        f.stop = c.stop();
        return f;
    }
    f.header_complete = true;
    std::optional<IndexEntryFields> previous;
    std::uint64_t index = 0;
    f.entries_present = read_elements(c, f.entry_count, kIndexEntryBytes, limit, "entry", f.entries,
                                      [&](IndexEntryFields& e) {
                                          c.read(e.relative_offset, "relative_offset");
                                          c.read(e.position, "position");
                                          c.read(e.max_timestamp_ms, "max_timestamp_ms");
                                          if (const auto bad = check_monotonic(e, index, previous);
                                              bad && !f.first_non_monotonic) {
                                              f.first_non_monotonic = bad;
                                          }
                                          ++index;
                                      });
    f.computed_entries_crc =
        crc_of(data, kIndexHeaderBytes,
               kIndexHeaderBytes + static_cast<std::size_t>(f.entries_present) * kIndexEntryBytes);
    if (!c.stop()) {
        f.trailing_bytes = c.remaining();
    }
    f.stop = c.stop();
    return f;
}

CheckpointFields read_checkpoint_fields(ByteSpan data, std::size_t limit) {
    CheckpointFields f;
    Cursor c(data);
    c.read(f.magic, "magic");
    c.read(f.version, "format_version");
    c.read(f.flags, "flags");
    c.read(f.base_offset, "base_offset");
    c.read(f.durable_size, "durable_size");
    c.read(f.next_offset, "next_offset");
    f.header_complete = !c.stop();
    if (c.read(f.entry_count, "index entry count")) {
        std::optional<IndexEntryFields> previous;
        std::uint64_t index = 0;
        f.entries_present =
            read_elements(c, f.entry_count, kIndexEntryBytes, limit, "index entry", f.entries,
                          [&](IndexEntryFields& e) {
                              c.read(e.relative_offset, "relative_offset");
                              c.read(e.position, "position");
                              c.read(e.max_timestamp_ms, "max_timestamp_ms");
                              if (const auto bad = check_monotonic(e, index, previous);
                                  bad && !f.first_non_monotonic) {
                                  f.first_non_monotonic = bad;
                              }
                              ++index;
                          });
    }
    if (c.read(f.producer_count, "producer batch count")) {
        f.producers_present =
            read_elements(c, f.producer_count, kProducerBatchBytes, limit, "producer batch",
                          f.producers, [&](ProducerBatchFields& p) {
                              c.read(p.producer_id, "producer_id");
                              c.read(p.epoch, "epoch");
                              c.read(p.base_sequence, "base_sequence");
                              c.read(p.base_offset, "base_offset");
                              c.read(p.record_count, "record_count");
                          });
    }
    if (!c.stop()) {
        f.computed_crc = crc_of(data, 0, c.position());
        f.crc_present = c.read(f.stored_crc, "checksum");
    }
    if (!c.stop()) {
        f.trailing_bytes = c.remaining();
    }
    f.stop = c.stop();
    return f;
}

RepairIntentFields read_repair_intent_fields(ByteSpan data, std::size_t limit) {
    RepairIntentFields f;
    Cursor c(data);
    c.read(f.magic, "magic");
    c.read(f.version, "format_version");
    c.read(f.flags, "flags");
    f.header_complete = !c.stop();
    std::uint32_t path_length = 0;
    if (c.read(path_length, "quarantine path length")) {
        if (path_length > c.remaining()) {
            c.fail(
                std::format("the quarantine path declares {} bytes at byte {}, but only {} "
                            "remain",
                            path_length, c.position(), c.remaining()));
        } else {
            f.quarantine = escape_bytes(data.subspan(c.position(), path_length), path_length);
            c.skip(path_length, "quarantine path");
        }
    }
    if (c.read(f.step_count, "step count")) {
        f.steps_present = read_elements(c, f.step_count, kRepairStepBytes, limit, "step", f.steps,
                                        [&](RepairStepFields& s) {
                                            c.read(s.action, "action");
                                            c.read(s.reserved, "reserved");
                                            c.read(s.header_flags, "header flags");
                                            c.read(s.source, "source");
                                            c.read(s.target, "target");
                                            c.read(s.begin, "bytes.begin");
                                            c.read(s.end, "bytes.end");
                                            c.read(s.header_base_offset, "header base offset");
                                            c.read(s.header_created_ms, "header created_ms");
                                            c.read(s.crc, "crc");
                                        });
    }
    if (!c.stop()) {
        f.computed_crc = crc_of(data, 0, c.position());
        f.crc_present = c.read(f.stored_crc, "checksum");
    }
    if (!c.stop()) {
        f.trailing_bytes = c.remaining();
    }
    f.stop = c.stop();
    return f;
}

SnapshotHeaderFields read_snapshot_header_fields(ByteSpan data) {
    SnapshotHeaderFields f;
    Cursor c(data);
    c.read(f.magic, "magic");
    c.read(f.version, "format_version");
    c.read(f.flags, "flags");
    c.read(f.applied_offset, "applied_offset");
    c.read(f.payload_length, "payload_length");
    c.read(f.stored_payload_crc, "payload_crc");
    if (c.stop()) {
        f.stop = c.stop();
        return f;
    }
    f.complete = true;
    f.payload_present = std::min<std::uint64_t>(f.payload_length, c.remaining());
    f.computed_payload_crc =
        crc_of(data, kSnapshotHeaderSize,
               kSnapshotHeaderSize + static_cast<std::size_t>(f.payload_present));
    if (f.payload_present < f.payload_length) {
        c.fail(std::format("the payload declares {} bytes at byte {}, but only {} remain",
                           f.payload_length, c.position(), c.remaining()));
    } else {
        f.trailing_bytes = c.remaining() - f.payload_length;
    }
    f.stop = c.stop();
    return f;
}

std::string magic_text(std::uint32_t magic) {
    std::string out;
    for (unsigned i = 0; i < 4; ++i) {
        const auto c = static_cast<char>((magic >> (8U * i)) & 0xFFU);
        out.push_back(c >= 0x20 && c < 0x7F ? c : '.');
    }
    return out;
}

std::string escape_bytes(ByteSpan data, std::size_t max_bytes) {
    std::string out;
    const std::size_t n = std::min(data.size(), max_bytes);
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        const auto b = std::to_integer<std::uint8_t>(data[i]);
        switch (b) {
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (b >= 0x20 && b < 0x7F) {
                    out.push_back(static_cast<char>(b));
                } else {
                    out += std::format("\\x{:02x}", b);
                }
        }
    }
    if (data.size() > max_bytes) {
        out += "...";
    }
    return out;
}

}  // namespace rivet::operations
