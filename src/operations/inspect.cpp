#include "operations/inspect.hpp"

#include <algorithm>
#include <format>
#include <functional>
#include <limits>
#include <map>
#include <system_error>
#include <tuple>

#include "base/crc32c.hpp"
#include "base/try.hpp"
#include "catalog/data_directory.hpp"
#include "catalog/metadata_codec.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment.hpp"
#include "storage/segment_format.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using storage::kSegmentHeaderSize;

// Larger than any file of these kinds rivetd writes; a bigger one is not
// read into memory.
constexpr std::uint64_t kMaxIndexBytes = 64ULL << 20U;
constexpr std::uint64_t kMaxIntentBytes = 64ULL << 20U;
constexpr std::uint64_t kMaxSnapshotBytes = 1ULL << 30U;
constexpr std::uint64_t kMaxFormatBytes = 4096;
constexpr std::size_t kCrcChunkBytes = 1U << 20U;

std::string message_of(const Error& error) {
    return error.message();
}

// `path` made absolute against the working directory, without resolving
// symbolic links; unchanged if the working directory cannot be read.
fs::path absolute_path(const fs::path& path) {
    std::error_code ec;
    fs::path out = fs::absolute(path, ec);
    return ec ? path.lexically_normal() : out.lexically_normal();
}

// ---------------------------------------------------------------- walking

struct WalkedBatch {
    std::uint64_t position;
    const record::BatchHeader& header;
    ByteSpan bytes;
};

using BatchFn = std::function<Result<bool>(const WalkedBatch&)>;
using DamageFn = std::function<bool(const DamagedRange&)>;
using JumpFn = std::function<void(const OffsetJump&)>;

// Walks the batches of a segment file from just after its header, using the
// storage scanner's chunked reads and the record decoders. Every batch is
// fully validated (header, length, checksum, records). Without `resync` the
// walk ends at the first damage; with it, the damaged range is reported and
// the walk resumes at the next checksum-valid batch (find_batch_after).
class BatchWalker {
  public:
    BatchWalker(const io::File& file, std::uint64_t size, std::uint64_t base_offset)
        : file_(file), size_(size), expected_(base_offset), reader_(file, size) {}

    Status walk(bool resync, const BatchFn& on_batch, const DamageFn& on_damage,
                const JumpFn& on_jump) {
        std::uint64_t pos = kSegmentHeaderSize;
        std::size_t damaged = 0;
        while (pos < size_) {
            std::string reason;
            RIVET_ASSIGN_OR_RETURN(const std::optional<record::BatchHeader> header,
                                   check_batch_at(pos, reason));
            if (header.has_value()) {
                const record::BatchHeader h = *header;
                if (h.base_offset > expected_) {
                    on_jump(
                        OffsetJump{.position = pos, .expected = expected_, .found = h.base_offset});
                }
                RIVET_ASSIGN_OR_RETURN(const ByteSpan bytes, view_exact(pos, h.batch_length));
                RIVET_ASSIGN_OR_RETURN(const bool more, on_batch(WalkedBatch{pos, h, bytes}));
                valid_end_ = pos + h.batch_length;
                expected_ = h.next_offset();
                pos = valid_end_;
                if (!more) {
                    return {};
                }
                continue;
            }
            DamagedRange range{.begin = pos, .end = size_, .reason = std::move(reason)};
            std::optional<storage::FoundBatch> found;
            if (resync) {
                RIVET_ASSIGN_OR_RETURN(found,
                                       storage::find_batch_after(file_, size_, pos, expected_));
            }
            if (found) {
                range.end = found->position;
                range.valid_batch_after = true;
            }
            if (!on_damage(range) || !found) {
                return {};
            }
            if (++damaged >= kMaxDamagedRanges) {
                cut_short_ = true;
                return {};
            }
            pos = found->position;
            expected_ = found->header.base_offset;
        }
        return {};
    }

    [[nodiscard]] std::uint64_t valid_end() const noexcept { return valid_end_; }
    [[nodiscard]] std::uint64_t next_offset() const noexcept { return expected_; }
    [[nodiscard]] bool cut_short() const noexcept { return cut_short_; }

  private:
    // [pos, pos + length), which the caller has checked lies inside the file.
    Result<ByteSpan> view_exact(std::uint64_t pos, std::size_t length) {
        RIVET_ASSIGN_OR_RETURN(const std::optional<ByteSpan> view, reader_.view(pos, length));
        if (!view.has_value()) {
            return make_error(ErrorCode::internal, "bytes [{}, {}) are past the end of the file",
                              pos, pos + length);
        }
        return *view;
    }

    // The header of the valid batch at `pos`, or nullopt with `reason` set.
    Result<std::optional<record::BatchHeader>> check_batch_at(std::uint64_t pos,
                                                              std::string& reason) {
        const std::uint64_t remaining = size_ - pos;
        if (remaining < record::kBatchHeaderSize) {
            reason = std::format("{} bytes remain, fewer than a {}-byte batch header", remaining,
                                 record::kBatchHeaderSize);
            return std::optional<record::BatchHeader>();
        }
        RIVET_ASSIGN_OR_RETURN(const ByteSpan head, view_exact(pos, record::kBatchHeaderSize));
        Result<record::BatchHeader> header =
            record::decode_batch_header(head, storage::kScanBatchLimit, ErrorCode::corrupt_data);
        if (!header.ok()) {
            reason = "batch header: " + message_of(header.error());
            return std::optional<record::BatchHeader>();
        }
        if (header->batch_length > remaining) {
            reason = std::format("the batch declares {} bytes but only {} remain in the file",
                                 header->batch_length, remaining);
            return std::optional<record::BatchHeader>();
        }
        RIVET_ASSIGN_OR_RETURN(const ByteSpan bytes, view_exact(pos, header->batch_length));
        if (Status crc = record::verify_batch_checksum(bytes, *header, ErrorCode::corrupt_data);
            !crc.ok()) {
            reason = "checksum: " + message_of(crc.error());
            return std::optional<record::BatchHeader>();
        }
        if (Result<record::BatchHeader> valid =
                record::validate_batch(bytes, format_limits(), ErrorCode::corrupt_data);
            !valid.ok()) {
            reason = "records: " + message_of(valid.error());
            return std::optional<record::BatchHeader>();
        }
        if (header->base_offset < expected_) {
            reason = std::format("base offset {} goes back before {}, the offset expected here",
                                 header->base_offset, expected_);
            return std::optional<record::BatchHeader>();
        }
        return std::optional<record::BatchHeader>(*header);
    }

    const io::File& file_;
    std::uint64_t size_;
    std::uint64_t expected_;
    storage::ChunkReader reader_;
    std::uint64_t valid_end_ = kSegmentHeaderSize;
    bool cut_short_ = false;
};

BatchSummary summarize(const WalkedBatch& b) {
    const record::BatchHeader& h = b.header;
    const auto codec = static_cast<std::uint8_t>(h.attributes & record::kAttrCompressionMask);
    return BatchSummary{
        .position = b.position,
        .length = h.batch_length,
        .base_offset = h.base_offset,
        .last_offset = h.last_offset(),
        .record_count = h.record_count,
        .first_timestamp_ms = h.first_timestamp_ms,
        .max_timestamp_ms = h.max_timestamp_ms,
        .attributes = h.attributes,
        .compression = codec == 0   ? std::string("none")
                       : codec == 1 ? std::string("zstd")
                                    : std::format("codec {}", codec),
        .producer = h.producer,
        .crc = h.crc,
    };
}

// Appends up to `budget` records of `b` to `summary`; returns how many.
std::size_t list_records(const WalkedBatch& b, std::size_t budget, std::size_t preview,
                         BatchSummary& summary) {
    record::RecordIterator records(b.bytes, b.header);
    std::size_t listed = 0;
    while (listed < budget) {
        Result<std::optional<record::RecordView>> next = records.next();
        if (!next.ok()) {
            summary.records_problem = message_of(next.error());
            break;
        }
        const std::optional<record::RecordView>& maybe = *next;
        if (!maybe.has_value()) {
            break;
        }
        const record::RecordView& r = *maybe;
        RecordSummary out{.offset = r.offset,
                          .timestamp_ms = r.timestamp_ms,
                          .value_size = r.value.size(),
                          .value = escape_bytes(r.value, preview),
                          .headers = r.headers.size()};
        if (r.key) {
            out.key_size = r.key->size();
            out.key = escape_bytes(*r.key, preview);
        }
        summary.records.push_back(std::move(out));
        ++listed;
    }
    return listed;
}

Result<Bytes> read_range(const io::File& file, std::uint64_t begin, std::uint64_t end) {
    Bytes out(end - begin);
    RIVET_TRY(io::read_exact(file, begin, out, ErrorCode::io_error));
    return out;
}

// ---------------------------------------------------------------- segments

Result<SegmentReport> inspect_segment(io::FileSystem& fs, const fs::path& path,
                                      std::optional<std::uint64_t> name_base,
                                      const InspectOptions& options) {
    SegmentReport report;
    report.name_base_offset = name_base;
    report.with_records = options.records && !options.around;
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(report.file_size, file->size());
    const std::uint64_t head_size = std::min<std::uint64_t>(report.file_size, kSegmentHeaderSize);
    RIVET_ASSIGN_OR_RETURN(const Bytes head, read_range(*file, 0, head_size));
    report.header = read_segment_header_fields(head);
    if (head_size < kSegmentHeaderSize) {
        report.header_problem = std::format("the file is {} bytes, shorter than the {}-byte header",
                                            report.file_size, kSegmentHeaderSize);
    } else if (Result<storage::SegmentHeader> decoded = storage::decode_segment_header(head, path);
               !decoded.ok()) {
        report.header_problem = message_of(decoded.error());
    } else {
        report.follows_gap = decoded->follows_gap();
        if (name_base && decoded->base_offset != *name_base) {
            report.header_problem =
                std::format("the header's base offset {} is not the {} in the file name",
                            decoded->base_offset, *name_base);
        }
    }
    if (report.file_size <= kSegmentHeaderSize) {
        if (options.around.has_value()) {
            const std::uint64_t at = *options.around;
            report.around = AroundWindow{
                .position = at,
                .where = at < kSegmentHeaderSize ? std::string("header") : std::string("end"),
                .dump_begin = 0,
                .dump = head};
        }
        return report;
    }

    const std::uint64_t base = name_base.value_or(report.header.base_offset);
    const bool want_around = options.around.has_value();
    const std::uint64_t at = options.around.value_or(0);
    const std::uint64_t ctx = std::min(options.context_bytes, kMaxContextBytes);
    AroundWindow window{.position = at};
    if (want_around && at < kSegmentHeaderSize) {
        window.where = "header";
    } else if (want_around && at >= report.file_size) {
        window.where = "end";
    }
    const bool locate = want_around && window.where.empty();

    BatchWalker walker(*file, report.file_size, base);
    const BatchFn on_batch = [&](const WalkedBatch& b) -> Result<bool> {
        ++report.batches;
        report.records += b.header.record_count;
        report.valid_bytes += b.header.batch_length;
        if (!report.first_offset) {
            report.first_offset = b.header.base_offset;
        }
        report.last_offset = b.header.last_offset();
        if (want_around) {
            const std::uint64_t end = b.position + b.header.batch_length;
            if (locate && b.position <= at && at < end) {
                window.where = "batch";
                window.containing = summarize(b);
            } else if (end <= at) {
                window.before = summarize(b);
            } else if (b.position > at && !window.after.has_value()) {
                window.after = summarize(b);
            }
            return true;  // on to the end: the totals and damage cover the whole file
        }
        if (report.listed.size() < options.limit) {
            BatchSummary summary = summarize(b);
            if (options.records && report.records_listed < options.limit) {
                report.records_listed +=
                    list_records(b, options.limit - report.records_listed,
                                 std::min(options.preview_bytes, kMaxPreviewBytes), summary);
            }
            report.listed.push_back(std::move(summary));
        }
        return true;
    };
    const DamageFn on_damage = [&](const DamagedRange& range) {
        report.damage.push_back(range);
        if (locate && range.begin <= at && at < range.end) {
            window.where = "damage";
            window.damage = range;
        }
        return true;
    };
    const JumpFn on_jump = [&](const OffsetJump& jump) { report.jumps.push_back(jump); };
    RIVET_TRY(walker.walk(/*resync=*/true, on_batch, on_damage, on_jump));
    report.scan_cut_short = walker.cut_short();

    if (want_around) {
        std::uint64_t lo = at >= ctx ? at - ctx : 0;
        std::uint64_t hi = std::min(report.file_size, at + ctx);
        if (const auto& c = window.containing; c.has_value()) {
            lo = std::max(lo, c->position);
            hi = std::min(hi, c->end());
        } else if (const auto& d = window.damage; d.has_value()) {
            lo = std::max(lo, d->begin);
            hi = std::min(hi, d->end);
        } else if (window.where == "end") {
            lo = report.file_size >= ctx ? report.file_size - ctx : 0;
            hi = report.file_size;
        } else if (window.where.empty()) {
            window.where = "unscanned";  // past kMaxDamagedRanges
        }
        if (lo < hi) {
            RIVET_ASSIGN_OR_RETURN(window.dump, read_range(*file, lo, hi));
        }
        window.dump_begin = lo;
        report.around = std::move(window);
    }
    return report;
}

// ---------------------------------------------------------- index entries

struct ProducerExpectation {
    ProducerBatchFields fields;
    bool seen = false;
};

// Checks `entries` (an index's or a checkpoint's) against the valid prefix
// of the segment at `segment_path`. For a checkpoint, `durable_size`,
// `next_offset` and `producers` are checked too.
Result<Agreement> check_against_segment(io::FileSystem& fs, const fs::path& segment_path,
                                        std::uint64_t base,
                                        const std::vector<IndexEntryFields>& entries,
                                        std::optional<std::uint64_t> durable_size,
                                        std::optional<std::uint64_t> next_offset,
                                        const std::vector<ProducerBatchFields>* producers) {
    Agreement a;
    RIVET_ASSIGN_OR_RETURN(a.segment_present, fs.exists(segment_path));
    if (!a.segment_present) {
        a.problem = std::format("there is no segment {} to check it against",
                                segment_path.filename().string());
        return a;
    }
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(segment_path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(a.segment_size, file->size());

    std::map<std::uint64_t, ProducerExpectation> expected_producers;
    if (producers != nullptr) {
        for (const ProducerBatchFields& p : *producers) {
            expected_producers[p.base_offset] = {.fields = p};
        }
    }
    std::size_t j = 0;
    std::optional<std::int64_t> running_max;
    std::uint64_t last_next_offset = base;
    const auto fail = [&](std::string problem) {
        if (a.problem.empty()) {
            a.problem = std::move(problem);
        }
        return false;
    };
    const BatchFn on_batch = [&](const WalkedBatch& b) -> Result<bool> {
        const std::uint64_t end = b.position + b.header.batch_length;
        if (durable_size && b.position >= *durable_size) {
            return false;
        }
        if (durable_size && end > *durable_size) {
            return fail(std::format("durable_size {} falls inside the batch at bytes [{}, {})",
                                    *durable_size, b.position, end));
        }
        running_max =
            std::max(running_max.value_or(b.header.max_timestamp_ms), b.header.max_timestamp_ms);
        if (j < entries.size() && entries[j].position < b.position) {
            return fail(std::format("entry {} points at byte {}, which is not the start of a batch",
                                    j, entries[j].position));
        }
        if (j < entries.size() && entries[j].position == b.position) {
            const IndexEntryFields& e = entries[j];
            if (base + e.relative_offset != b.header.base_offset) {
                return fail(
                    std::format("entry {} at byte {} says offset {}, but the batch there "
                                "starts at offset {}",
                                j, e.position, base + e.relative_offset, b.header.base_offset));
            }
            if (e.max_timestamp_ms != *running_max) {
                return fail(
                    std::format("entry {} at byte {} says the maximum timestamp so far is "
                                "{}, but it is {}",
                                j, e.position, e.max_timestamp_ms, *running_max));
            }
            ++j;
        }
        if (b.header.producer) {
            if (const auto it = expected_producers.find(b.header.base_offset);
                it != expected_producers.end()) {
                const record::ProducerInfo& p = *b.header.producer;
                const ProducerBatchFields& want = it->second.fields;
                if (p.producer_id != want.producer_id || p.producer_epoch != want.epoch
                    || p.base_sequence != want.base_sequence
                    || b.header.record_count != want.record_count) {
                    return fail(
                        std::format("the producer batch at offset {} does not match the "
                                    "batch there",
                                    b.header.base_offset));
                }
                it->second.seen = true;
            }
        }
        last_next_offset = b.header.next_offset();
        return true;
    };
    BatchWalker walker(*file, a.segment_size, base);
    RIVET_TRY(walker.walk(/*resync=*/false, on_batch, [](const DamagedRange&) { return false; },
                          [](const OffsetJump&) {}));
    a.valid_end = walker.valid_end();
    if (!a.problem.empty()) {
        return a;
    }
    if (!entries.empty() && entries.front().position != kSegmentHeaderSize) {
        a.problem = std::format("the first entry points at byte {}, not at the first batch ({})",
                                entries.front().position, kSegmentHeaderSize);
        return a;
    }
    if (j < entries.size()) {
        a.problem = std::format(
            "entry {} points at byte {}, beyond the segment's valid data, "
            "which ends at {}",
            j, entries[j].position, a.valid_end);
        return a;
    }
    if (durable_size) {
        if (a.valid_end < *durable_size) {
            a.problem = std::format(
                "the segment's valid data ends at byte {}, before the durable size {}: records "
                "that were durable are damaged or missing, and startup fails the partition",
                a.valid_end, *durable_size);
            return a;
        }
        if (next_offset && last_next_offset != *next_offset) {
            a.problem = std::format(
                "the batches below the durable size end at offset {}, not at "
                "next_offset {}",
                last_next_offset, *next_offset);
            return a;
        }
    }
    for (const auto& [offset, p] : expected_producers) {
        if (!p.seen) {
            a.problem =
                std::format("no producer batch starts at offset {} below the durable size", offset);
            return a;
        }
    }
    return a;
}

std::vector<IndexEntryFields> first_n(std::vector<IndexEntryFields> all, std::size_t n) {
    if (all.size() > n) {
        all.resize(n);
    }
    return all;
}

Result<std::uint64_t> file_size_of(io::FileSystem& fs, const fs::path& path) {
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    return file->size();
}

Result<IndexReport> inspect_index(io::FileSystem& fs, const fs::path& path,
                                  std::optional<std::uint64_t> name_base,
                                  const InspectOptions& options) {
    IndexReport report;
    report.name_base_offset = name_base;
    RIVET_ASSIGN_OR_RETURN(report.file_size, file_size_of(fs, path));
    if (report.file_size > kMaxIndexBytes) {
        report.verdict = std::format("the file is {} bytes, larger than any index ({}); not read",
                                     report.file_size, kMaxIndexBytes);
        return report;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes data, io::read_file(fs, path, kMaxIndexBytes));
    IndexFields all = read_index_fields(data, std::numeric_limits<std::size_t>::max());
    const std::uint64_t base = name_base.value_or(all.base_offset);
    const fs::path segment = path.parent_path() / storage::segment_file_name(base);
    RIVET_ASSIGN_OR_RETURN(
        report.agreement,
        check_against_segment(fs, segment, base, all.entries, std::nullopt, std::nullopt, nullptr));
    // Without the segment, judge the index against the size it records.
    const std::uint64_t segment_size =
        report.agreement.segment_present ? report.agreement.segment_size : all.segment_size;
    if (segment_size > std::numeric_limits<std::uint32_t>::max()) {
        report.verdict = "the segment is larger than an index can describe";
    } else if (Result<storage::OffsetIndex> decoded = storage::OffsetIndex::decode(
                   data, base, static_cast<std::uint32_t>(segment_size),
                   storage::kDefaultIndexIntervalBytes);
               !decoded.ok()) {
        report.verdict = message_of(decoded.error());
    }
    all.entries = first_n(std::move(all.entries), options.limit);
    report.fields = std::move(all);
    return report;
}

Result<CheckpointReport> inspect_checkpoint(io::FileSystem& fs, const fs::path& path,
                                            std::optional<std::uint64_t> name_base,
                                            const InspectOptions& options) {
    CheckpointReport report;
    report.name_base_offset = name_base;
    RIVET_ASSIGN_OR_RETURN(report.file_size, file_size_of(fs, path));
    if (report.file_size > storage::kMaxCheckpointBytes) {
        report.verdict = std::format(
            "the file is {} bytes, larger than any checkpoint ({}); "
            "not read",
            report.file_size, storage::kMaxCheckpointBytes);
        return report;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes data, io::read_file(fs, path, storage::kMaxCheckpointBytes));
    CheckpointFields all = read_checkpoint_fields(data, std::numeric_limits<std::size_t>::max());
    const std::uint64_t base = name_base.value_or(all.base_offset);
    if (Result<storage::RecoveryCheckpoint> decoded =
            storage::decode_recovery_checkpoint(data, base);
        !decoded.ok()) {
        report.verdict = message_of(decoded.error());
    }
    if (all.header_complete) {
        RIVET_ASSIGN_OR_RETURN(
            report.agreement,
            check_against_segment(fs, path.parent_path() / storage::segment_file_name(base), base,
                                  all.entries, all.durable_size, all.next_offset, &all.producers));
    }
    // Startup uses the checkpoint of the last segment only.
    RIVET_ASSIGN_OR_RETURN(const std::vector<std::string> names,
                           fs.list_directory(path.parent_path()));
    std::optional<std::uint64_t> last;
    for (const std::string& name : names) {
        if (const auto b = storage::parse_segment_file_name(name)) {
            last = std::max(last.value_or(*b), *b);
        }
    }
    report.for_active_segment = last && *last == base;
    all.entries = first_n(std::move(all.entries), options.limit);
    if (all.producers.size() > options.limit) {
        all.producers.resize(options.limit);
    }
    report.fields = std::move(all);
    return report;
}

// ---------------------------------------------------------------- REPAIR

Result<std::uint32_t> crc_of_range(const io::File& file, std::uint64_t begin, std::uint64_t end) {
    std::uint32_t crc = 0;
    Bytes buffer;
    for (std::uint64_t at = begin; at < end;) {
        const auto n = static_cast<std::size_t>(std::min<std::uint64_t>(kCrcChunkBytes, end - at));
        buffer.resize(n);
        RIVET_TRY(io::read_exact(file, at, buffer, ErrorCode::io_error));
        crc = crc32c_extend(crc, buffer);
        at += n;
    }
    return crc;
}

// Whether `path` holds `expected_size` bytes whose checksum over [skip, size)
// is `crc`; and if it exists at all.
struct Holding {
    bool exists = false;
    bool matches = false;
    std::uint64_t size = 0;
};

Result<Holding> holding(io::FileSystem& fs, const fs::path& path, std::uint64_t expected_size,
                        std::uint64_t skip, std::uint32_t crc) {
    Holding h;
    RIVET_ASSIGN_OR_RETURN(h.exists, fs.exists(path));
    if (!h.exists) {
        return h;
    }
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(h.size, file->size());
    if (h.size == expected_size) {
        RIVET_ASSIGN_OR_RETURN(const std::uint32_t actual, crc_of_range(*file, skip, h.size));
        h.matches = actual == crc;
    }
    return h;
}

Result<bool> header_is(io::FileSystem& fs, const fs::path& path, const Bytes& header) {
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
    if (size < kSegmentHeaderSize) {
        return false;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes current, read_range(*file, 0, kSegmentHeaderSize));
    return current == header;
}

// The status of one recorded step, judged as rivet-admin repair --apply
// judges it when resuming (src/storage/repair_apply.cpp): a step whose effect
// is present is skipped.
Result<std::pair<StepStatus, std::string>> step_status(io::FileSystem& fs, const fs::path& dir,
                                                       const fs::path& quarantine,
                                                       const storage::RepairStep& step) {
    using storage::RepairAction;
    const fs::path target = dir / storage::segment_file_name(step.target);
    switch (step.action) {
        case RepairAction::quarantine: {
            const fs::path dest = storage::quarantine_file(quarantine, step);
            RIVET_ASSIGN_OR_RETURN(const Holding h,
                                   holding(fs, dest, step.bytes.size(), 0, step.crc));
            if (h.matches) {
                return std::pair{StepStatus::done, dest.string()};
            }
            return std::pair{StepStatus::pending,
                             h.exists ? std::format("{} exists but does not hold the planned bytes",
                                                    dest.string())
                                      : std::format("{} does not exist yet", dest.string())};
        }
        case RepairAction::create_segment: {
            const Bytes header = storage::encode_segment_header(step.header);
            RIVET_ASSIGN_OR_RETURN(const Holding h,
                                   holding(fs, target, kSegmentHeaderSize + step.bytes.size(),
                                           kSegmentHeaderSize, step.crc));
            if (h.matches) {
                RIVET_ASSIGN_OR_RETURN(const bool same_header, header_is(fs, target, header));
                if (same_header) {
                    return std::pair{StepStatus::done, std::string()};
                }
            }
            if (h.exists && step.source != step.target) {
                return std::pair{StepStatus::blocked,
                                 std::format("{} exists but is not the segment this step creates",
                                             target.filename().string())};
            }
            return std::pair{StepStatus::pending, std::string()};
        }
        case RepairAction::rewrite_header: {
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(target));
            if (!exists) {
                return std::pair{StepStatus::blocked,
                                 std::format("{} does not exist", target.filename().string())};
            }
            RIVET_ASSIGN_OR_RETURN(
                const bool same,
                header_is(fs, target, storage::encode_segment_header(step.header)));
            return std::pair{same ? StepStatus::done : StepStatus::pending, std::string()};
        }
        case RepairAction::truncate: {
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(target));
            if (!exists) {
                return std::pair{StepStatus::blocked,
                                 std::format("{} does not exist", target.filename().string())};
            }
            RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file_size_of(fs, target));
            if (size == step.bytes.end) {
                return std::pair{StepStatus::done, std::string()};
            }
            if (size < step.bytes.end) {
                return std::pair{StepStatus::blocked,
                                 std::format("{} is {} bytes, shorter than the {} the step keeps",
                                             target.filename().string(), size, step.bytes.end)};
            }
            return std::pair{StepStatus::pending,
                             std::format("{} is {} bytes", target.filename().string(), size)};
        }
        case RepairAction::remove_segment: {
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(target));
            return std::pair{exists ? StepStatus::pending : StepStatus::done, std::string()};
        }
        case RepairAction::remove_index: {
            RIVET_ASSIGN_OR_RETURN(const bool index,
                                   fs.exists(dir / storage::index_file_name(step.target)));
            RIVET_ASSIGN_OR_RETURN(const bool checkpoint,
                                   fs.exists(dir / storage::checkpoint_file_name(step.target)));
            return std::pair{index || checkpoint ? StepStatus::pending : StepStatus::done,
                             std::string()};
        }
    }
    return make_error(ErrorCode::internal, "unknown repair action");
}

Result<RepairIntentReport> inspect_repair_intent(io::FileSystem& fs, const fs::path& path,
                                                 const InspectOptions& options) {
    RepairIntentReport report;
    RIVET_ASSIGN_OR_RETURN(report.file_size, file_size_of(fs, path));
    if (report.file_size > kMaxIntentBytes) {
        report.verdict = std::format(
            "the file is {} bytes, larger than any repair intent ({}); "
            "not read",
            report.file_size, kMaxIntentBytes);
        return report;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes data, io::read_file(fs, path, kMaxIntentBytes));
    report.fields = read_repair_intent_fields(data, options.limit);
    Result<storage::RepairIntent> intent = storage::decode_repair_intent(data);
    if (!intent.ok()) {
        report.verdict = message_of(intent.error());
        for (const RepairStepFields& f : report.fields.steps) {
            report.steps.push_back({.fields = f});
        }
        return report;
    }
    for (std::size_t i = 0; i < intent->steps.size(); ++i) {
        const storage::RepairStep& step = intent->steps[i];
        RIVET_ASSIGN_OR_RETURN(const auto status,
                               step_status(fs, path.parent_path(), intent->quarantine, step));
        switch (status.first) {
            case StepStatus::done:
                ++report.done;
                break;
            case StepStatus::pending:
                ++report.pending;
                break;
            case StepStatus::blocked:
                ++report.blocked;
                break;
        }
        if (i < report.fields.steps.size()) {
            report.steps.push_back({.fields = report.fields.steps[i],
                                    .description = storage::describe(step),
                                    .status = status.first,
                                    .note = status.second});
        }
    }
    return report;
}

// ---------------------------------------------------------------- catalog

TopicSummary summarize(const catalog::TopicInfo& t) {
    return TopicSummary{
        .id = t.id,
        .name = escape_bytes(as_bytes(t.name), t.name.size()),
        .partitions = t.partitions,
        .state = t.state == catalog::TopicState::active ? "active" : "deleting",
        .durability = std::string(catalog::to_string(t.config.durability)),
        .retention_ms = t.config.retention_ms,
        .retention_bytes = t.config.retention_bytes,
        .segment_bytes = t.config.segment_bytes,
        .segment_ms = t.config.segment_ms,
        .max_batch_bytes = t.config.max_batch_bytes,
        .created_ms = t.created_ms,
    };
}

Result<SnapshotReport> inspect_snapshot(io::FileSystem& fs, const fs::path& path,
                                        const InspectOptions& options) {
    SnapshotReport report;
    RIVET_ASSIGN_OR_RETURN(report.file_size, file_size_of(fs, path));
    if (report.file_size > kMaxSnapshotBytes) {
        report.verdict =
            std::format("the file is {} bytes, larger than rivetd reads ({}); not read",
                        report.file_size, kMaxSnapshotBytes);
        return report;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes data, io::read_file(fs, path, kMaxSnapshotBytes));
    report.header = read_snapshot_header_fields(data);
    Result<catalog::Snapshot> snapshot = catalog::decode_snapshot(data);
    if (!snapshot.ok()) {
        report.verdict = message_of(snapshot.error());
        return report;
    }
    const catalog::CatalogState& state = snapshot->state;
    report.next_topic_id = state.next_topic_id;
    report.incarnation = state.incarnation;
    report.topic_count = state.topics.size();
    report.position_count = state.positions.size();
    for (const auto& [id, topic] : state.topics) {
        if (report.topics.size() >= options.limit) {
            break;
        }
        report.topics.push_back(summarize(topic));
    }
    for (const auto& [key, position] : state.positions) {
        if (report.positions.size() >= options.limit) {
            break;
        }
        report.positions.push_back(PositionSummary{
            .group = escape_bytes(as_bytes(key.group), key.group.size()),
            .topic_id = key.topic_id,
            .partition = key.partition,
            .offset = position.offset,
            .generation = position.generation,
            .metadata = escape_bytes(as_bytes(position.metadata), kMaxPreviewBytes),
            .commit_time_ms = position.commit_time_ms,
        });
    }
    return report;
}

std::string config_text(const catalog::TopicConfig& c) {
    return std::format(
        "durability {}, retention_ms {}, retention_bytes {}, segment_bytes {}, segment_ms {}, "
        "max_batch_bytes {}",
        catalog::to_string(c.durability),
        c.retention_ms ? std::to_string(*c.retention_ms) : std::string("unlimited"),
        c.retention_bytes ? std::to_string(*c.retention_bytes) : std::string("unlimited"),
        c.segment_bytes, c.segment_ms, c.max_batch_bytes);
}

constexpr std::size_t kCommitsShown = 4;

// The name and a one-line description of a decoded entry.
std::pair<std::string, std::string> describe_entry(const catalog::MetadataEntry& entry) {
    struct Describe {
        std::pair<std::string, std::string> operator()(const catalog::ServerStarted& e) const {
            return {"server_started", std::format("incarnation {}", e.incarnation)};
        }
        std::pair<std::string, std::string> operator()(const catalog::TopicCreated& e) const {
            return {
                "topic_created",
                std::format("topic {} \"{}\", {} partitions, created_ms {}, {}", e.topic.id,
                            escape_bytes(as_bytes(e.topic.name), e.topic.name.size()),
                            e.topic.partitions, e.topic.created_ms, config_text(e.topic.config))};
        }
        std::pair<std::string, std::string> operator()(const catalog::TopicConfigUpdated& e) const {
            return {"topic_config_updated",
                    std::format("topic {}: {}", e.topic_id, config_text(e.config))};
        }
        std::pair<std::string, std::string> operator()(const catalog::TopicDeleting& e) const {
            return {"topic_deleting", std::format("topic {}", e.topic_id)};
        }
        std::pair<std::string, std::string> operator()(const catalog::TopicDeleted& e) const {
            return {"topic_deleted", std::format("topic {}", e.topic_id)};
        }
        std::pair<std::string, std::string> operator()(
            const catalog::TopicPartitionsAdded& e) const {
            return {"topic_partitions_added",
                    std::format("topic {} grows to {} partitions", e.topic_id, e.partitions)};
        }
        std::pair<std::string, std::string> operator()(const catalog::OffsetsCommitted& e) const {
            std::string text =
                std::format("group \"{}\", commit_time_ms {}, {} position{}",
                            escape_bytes(as_bytes(e.group), e.group.size()), e.commit_time_ms,
                            e.commits.size(), e.commits.size() == 1 ? "" : "s");
            for (std::size_t i = 0; i < e.commits.size() && i < kCommitsShown; ++i) {
                const catalog::OffsetCommit& c = e.commits[i];
                text += std::format("{}topic {}/{} at {} (generation {})", i == 0 ? ": " : ", ",
                                    c.topic_id, c.partition, c.offset, c.generation);
            }
            if (e.commits.size() > kCommitsShown) {
                text += ", ...";
            }
            return {"offsets_committed", std::move(text)};
        }
    };
    return std::visit(Describe{}, entry);
}

Result<MetadataLogReport> inspect_metadata_log(io::FileSystem& fs, const fs::path& log_dir,
                                               const InspectOptions& options) {
    MetadataLogReport report;
    const fs::path root = log_dir.parent_path().parent_path();
    const BatchVisitor visitor = [&](std::uint64_t, const record::BatchHeader& header,
                                     ByteSpan batch) -> Result<bool> {
        record::RecordIterator records(batch, header);
        for (;;) {
            RIVET_ASSIGN_OR_RETURN(const auto rec, records.next());
            if (!rec) {
                return true;
            }
            ++report.entries;
            MetadataEntrySummary s{.offset = rec->offset};
            if (rec->value.size() >= 2) {
                s.type = static_cast<std::uint16_t>(
                    std::to_integer<std::uint16_t>(rec->value[0])
                    | (std::to_integer<std::uint16_t>(rec->value[1]) << 8U));
            }
            Result<catalog::MetadataEntry> entry = catalog::decode_entry(rec->value);
            if (entry.ok()) {
                std::tie(s.type_name, s.summary) = describe_entry(*entry);
            } else {
                s.decodes = false;
                s.type_name = entry.code() == ErrorCode::unsupported_format ? "unknown" : "invalid";
                s.summary = message_of(entry.error());
                if (!report.first_undecodable) {
                    report.first_undecodable = s;
                }
            }
            if (report.listed.size() < options.limit) {
                report.listed.push_back(std::move(s));
            }
        }
    };
    RIVET_ASSIGN_OR_RETURN(const PartitionScan scan,
                           scan_partition(fs, root, "meta/log", {}, report.findings, &visitor));
    report.segments = scan.segments.size();
    report.log_start_offset = scan.log_start_offset;
    report.log_end_offset = scan.log_end_offset;
    return report;
}

Result<FormatReport> inspect_format(io::FileSystem& fs, const fs::path& path) {
    FormatReport report;
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file_size_of(fs, path));
    if (size > kMaxFormatBytes) {
        report.content = std::format("({} bytes; not read)", size);
        report.expected = escape_bytes(as_bytes(catalog::kFormatMarker), kMaxFormatBytes);
        return report;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes data, io::read_file(fs, path, kMaxFormatBytes));
    report.content = escape_bytes(data, kMaxFormatBytes);
    report.expected = escape_bytes(as_bytes(catalog::kFormatMarker), kMaxFormatBytes);
    report.matches = as_string_view(data) == catalog::kFormatMarker;
    return report;
}

// ---------------------------------------------------------------- problems

void segment_problems(const SegmentReport& r, std::vector<std::string>& out) {
    if (!r.header_problem.empty()) {
        out.push_back("header: " + r.header_problem);
    }
    for (const DamagedRange& d : r.damage) {
        out.push_back(std::format(
            "bytes [{}, {}) are damaged: {}{}", d.begin, d.end, d.reason,
            d.valid_batch_after ? "; valid batches follow" : "; nothing valid follows"));
    }
    for (const OffsetJump& j : r.jumps) {
        out.push_back(std::format("the batch at byte {} starts at offset {}, but {} was expected",
                                  j.position, j.found, j.expected));
    }
    if (r.scan_cut_short) {
        out.push_back(std::format("the scan stopped after {} damaged ranges", kMaxDamagedRanges));
    }
}

void fields_problems(const std::optional<DecodeStop>& stop, std::uint64_t trailing,
                     std::optional<std::uint64_t> non_monotonic, std::vector<std::string>& out) {
    if (stop) {
        out.push_back(std::format("decoding stopped at byte {}: {}", stop->position, stop->reason));
    }
    if (trailing > 0) {
        out.push_back(std::format("{} bytes follow the end of the encoding", trailing));
    }
    if (non_monotonic) {
        out.push_back(
            std::format("entry {} does not increase in both offset and position", *non_monotonic));
    }
}

std::vector<std::string> problems_of(const InspectBody& body) {
    std::vector<std::string> out;
    struct Collect {
        std::vector<std::string>& out;
        void operator()(const SegmentReport& r) const { segment_problems(r, out); }
        void operator()(const IndexReport& r) const {
            fields_problems(r.fields.stop, r.fields.trailing_bytes, r.fields.first_non_monotonic,
                            out);
            if (!r.verdict.empty()) {
                out.push_back("rivetd rejects it: " + r.verdict);
            }
            if (!r.agreement.problem.empty()) {
                out.push_back("disagrees with the segment: " + r.agreement.problem);
            }
        }
        void operator()(const CheckpointReport& r) const {
            fields_problems(r.fields.stop, r.fields.trailing_bytes, r.fields.first_non_monotonic,
                            out);
            if (!r.verdict.empty()) {
                out.push_back("rivetd ignores it: " + r.verdict);
            }
            if (!r.agreement.problem.empty()) {
                out.push_back("disagrees with the segment: " + r.agreement.problem);
            }
            if (!r.for_active_segment) {
                out.emplace_back("its segment is not the partition's last; startup removes it");
            }
        }
        void operator()(const RepairIntentReport& r) const {
            fields_problems(r.fields.stop, r.fields.trailing_bytes, std::nullopt, out);
            if (!r.verdict.empty()) {
                out.push_back("rivet-admin repair cannot resume it: " + r.verdict);
                return;
            }
            out.push_back(std::format(
                "a repair is pending: {} of {} steps done{}; the partition "
                "stays offline until rivet-admin repair --apply finishes it",
                r.done, r.done + r.pending + r.blocked,
                r.blocked > 0 ? std::format(", {} blocked", r.blocked) : std::string()));
        }
        void operator()(const SnapshotReport& r) const {
            fields_problems(r.header.stop, r.header.trailing_bytes, std::nullopt, out);
            if (!r.verdict.empty()) {
                out.push_back("rivetd refuses to start with it: " + r.verdict);
            }
        }
        void operator()(const MetadataLogReport& r) const {
            for (const Finding& f : r.findings) {
                out.push_back(std::format(
                    "{} {}{}: {}", to_string(f.severity), f.path,
                    f.position ? std::format(" @{}", *f.position) : std::string(), f.message));
            }
            if (r.first_undecodable) {
                out.push_back(
                    std::format("the entry at offset {} does not decode ({}); replay "
                                "stops there and rivetd refuses to start",
                                r.first_undecodable->offset, r.first_undecodable->summary));
            }
        }
        void operator()(const FormatReport& r) const {
            if (!r.matches) {
                out.push_back(std::format("FORMAT holds \"{}\"; this build reads \"{}\"", r.content,
                                          r.expected));
            }
        }
    };
    std::visit(Collect{out}, body);
    return out;
}

// What the file name says the file is, and its base offset if it has one.
std::optional<std::pair<InspectKind, std::optional<std::uint64_t>>> kind_from_name(
    const fs::path& path) {
    const std::string name = path.filename().string();
    if (const auto base = storage::parse_segment_file_name(name)) {
        return std::pair{InspectKind::segment, base};
    }
    if (const auto base = parse_index_file_name(name)) {
        return std::pair{InspectKind::index, base};
    }
    if (const auto base = storage::parse_checkpoint_file_name(name)) {
        return std::pair{InspectKind::checkpoint, base};
    }
    if (name == storage::kRepairIntentName) {
        return std::pair{InspectKind::repair_intent, std::optional<std::uint64_t>()};
    }
    if (name == "FORMAT") {
        return std::pair{InspectKind::format, std::optional<std::uint64_t>()};
    }
    if (name == "snapshot" && path.parent_path().filename() == "meta") {
        return std::pair{InspectKind::snapshot, std::optional<std::uint64_t>()};
    }
    if (name == "log" && path.parent_path().filename() == "meta") {
        return std::pair{InspectKind::metadata_log, std::optional<std::uint64_t>()};
    }
    return std::nullopt;
}

// The base offset a name carries, for a kind given explicitly.
std::optional<std::uint64_t> base_from_name(InspectKind kind, const fs::path& path) {
    const std::string name = path.filename().string();
    switch (kind) {
        case InspectKind::segment:
            return storage::parse_segment_file_name(name);
        case InspectKind::index:
            return parse_index_file_name(name);
        case InspectKind::checkpoint:
            return storage::parse_checkpoint_file_name(name);
        default:
            return std::nullopt;
    }
}

}  // namespace

std::string_view to_string(InspectKind kind) noexcept {
    switch (kind) {
        case InspectKind::segment:
            return "segment";
        case InspectKind::index:
            return "index";
        case InspectKind::checkpoint:
            return "checkpoint";
        case InspectKind::repair_intent:
            return "repair-intent";
        case InspectKind::snapshot:
            return "snapshot";
        case InspectKind::metadata_log:
            return "metadata-log";
        case InspectKind::format:
            return "format";
    }
    return "unknown";
}

std::optional<InspectKind> parse_inspect_kind(std::string_view name) noexcept {
    for (const InspectKind k : {InspectKind::segment, InspectKind::index, InspectKind::checkpoint,
                                InspectKind::repair_intent, InspectKind::snapshot,
                                InspectKind::metadata_log, InspectKind::format}) {
        if (to_string(k) == name) {
            return k;
        }
    }
    return std::nullopt;
}

std::string_view to_string(StepStatus status) noexcept {
    switch (status) {
        case StepStatus::done:
            return "done";
        case StepStatus::pending:
            return "pending";
        case StepStatus::blocked:
            return "blocked";
    }
    return "unknown";
}

Result<fs::path> find_data_directory(io::FileSystem& fs, const fs::path& path) {
    for (fs::path p = absolute_path(path); !p.empty(); p = p.parent_path()) {
        RIVET_ASSIGN_OR_RETURN(const bool marker, fs.exists(p / "FORMAT"));
        if (marker) {
            return p;
        }
        if (p == p.root_path()) {
            break;
        }
    }
    return fs::path();
}

Result<std::unique_ptr<io::FileLock>> lock_for_reading(io::FileSystem& fs, const fs::path& root,
                                                       bool take_lock) {
    if (!take_lock || root.empty()) {
        return std::unique_ptr<io::FileLock>();
    }
    RIVET_ASSIGN_OR_RETURN(const bool has_lock_file, fs.exists(root / "LOCK"));
    if (!has_lock_file) {
        return std::unique_ptr<io::FileLock>();
    }
    auto lock = fs.lock_shared(root / "LOCK");
    if (!lock.ok()) {
        if (lock.code() == ErrorCode::unavailable) {
            return make_error(ErrorCode::unavailable,
                              "{}; stop rivetd first, or pass --no-lock to read a live directory, "
                              "accepting that it may change while it is read",
                              lock.error().message());
        }
        return std::move(lock).error();
    }
    return std::move(lock).value();
}

Result<InspectReport> inspect_path(io::FileSystem& fs, const fs::path& given,
                                   const InspectOptions& options) {
    // "meta/log/" names the same directory as "meta/log".
    const fs::path path = given.has_filename() ? given : given.parent_path();
    if (options.preview_bytes > kMaxPreviewBytes) {
        return make_error(ErrorCode::invalid_argument, "the preview is at most {} bytes",
                          kMaxPreviewBytes);
    }
    if (options.context_bytes > kMaxContextBytes) {
        return make_error(ErrorCode::invalid_argument, "the context is at most {} bytes",
                          kMaxContextBytes);
    }
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(path));
    if (!exists) {
        return make_error(ErrorCode::not_found, "{} does not exist", path.string());
    }
    InspectReport report{.path = given};
    std::optional<std::uint64_t> name_base;
    if (options.kind) {
        report.kind = *options.kind;
        name_base = base_from_name(*options.kind, path);
    } else if (const auto named = kind_from_name(path)) {
        report.kind = named->first;
        name_base = named->second;
    } else {
        return make_error(
            ErrorCode::invalid_argument,
            "cannot tell what kind of file {} is from its name; pass --as with one of "
            "segment, index, checkpoint, repair-intent, snapshot, metadata-log, format",
            path.string());
    }
    if (options.around && report.kind != InspectKind::segment) {
        return make_error(ErrorCode::invalid_argument, "--around applies to segments only");
    }
    if (options.records && report.kind != InspectKind::segment) {
        return make_error(ErrorCode::invalid_argument, "--records applies to segments only");
    }
    RIVET_ASSIGN_OR_RETURN(report.data_dir, find_data_directory(fs, path));
    report.relative =
        report.data_dir.empty()
            ? path.string()
            : absolute_path(path).lexically_relative(report.data_dir).generic_string();
    RIVET_ASSIGN_OR_RETURN(const auto lock,
                           lock_for_reading(fs, report.data_dir, options.take_lock));
    report.locked = lock != nullptr;

    switch (report.kind) {
        case InspectKind::segment: {
            RIVET_ASSIGN_OR_RETURN(SegmentReport r, inspect_segment(fs, path, name_base, options));
            report.body = std::move(r);
            break;
        }
        case InspectKind::index: {
            RIVET_ASSIGN_OR_RETURN(IndexReport r, inspect_index(fs, path, name_base, options));
            report.body = std::move(r);
            break;
        }
        case InspectKind::checkpoint: {
            RIVET_ASSIGN_OR_RETURN(CheckpointReport r,
                                   inspect_checkpoint(fs, path, name_base, options));
            report.body = std::move(r);
            break;
        }
        case InspectKind::repair_intent: {
            RIVET_ASSIGN_OR_RETURN(RepairIntentReport r, inspect_repair_intent(fs, path, options));
            report.body = std::move(r);
            break;
        }
        case InspectKind::snapshot: {
            RIVET_ASSIGN_OR_RETURN(SnapshotReport r, inspect_snapshot(fs, path, options));
            report.body = std::move(r);
            break;
        }
        case InspectKind::metadata_log: {
            RIVET_ASSIGN_OR_RETURN(MetadataLogReport r, inspect_metadata_log(fs, path, options));
            report.body = std::move(r);
            break;
        }
        case InspectKind::format: {
            RIVET_ASSIGN_OR_RETURN(FormatReport r, inspect_format(fs, path));
            report.body = std::move(r);
            break;
        }
    }
    report.problems = problems_of(report.body);
    return report;
}

}  // namespace rivet::operations
