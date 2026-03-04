#include "operations/log_reader.hpp"

#include <algorithm>
#include <format>
#include <map>

#include "base/crc32c.hpp"
#include "base/try.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair.hpp"
#include "storage/segment.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using record::BatchHeader;
using record::kBatchHeaderSize;
using storage::kSegmentHeaderSize;

constexpr std::size_t kSearchWindow = 1U << 20U;

std::string rel(const fs::path& p) {
    return p.generic_string();
}

// Reads up to `length` bytes at `position` into `buf` (resized to what was read).
Status read_into(const io::File& file, std::uint64_t position, std::size_t length, Bytes& buf) {
    buf.resize(length);
    RIVET_ASSIGN_OR_RETURN(const std::size_t n, file.read_at(position, buf));
    buf.resize(n);
    return {};
}

// Checks the 32-byte segment header (storage-format.md, "Segment file").
void check_header(ByteSpan h, std::uint64_t base_offset, SegmentScan& scan) {
    const std::uint32_t magic = load_u32le(h.data());
    const std::uint16_t version = load_u16le(h.data() + 4);
    const std::uint16_t flags = load_u16le(h.data() + 6);
    const std::uint64_t base = load_u64le(h.data() + 8);
    const auto created = static_cast<std::int64_t>(load_u64le(h.data() + 16));
    const std::uint32_t reserved = load_u32le(h.data() + 24);
    const std::uint32_t crc = load_u32le(h.data() + 28);
    if (magic != storage::kSegmentMagic) {
        scan.header_problem = std::format("bad segment magic {:#010x}", magic);
    } else if (version != storage::kSegmentFormatVersion) {
        scan.unsupported_version = true;
        scan.header_problem = std::format("unsupported segment format version {}", version);
    } else if (crc32c(h.first(28)) != crc) {
        scan.header_problem = "segment header checksum mismatch";
    } else if (reserved != 0) {
        scan.header_problem = "segment header reserved field is not zero";
    } else if ((flags & ~storage::kKnownSegmentFlags) != 0) {
        scan.unsupported_version = true;
        scan.header_problem = std::format(
            "segment header has unknown flags {:#06x} (written by a newer server?)", flags);
    } else if (base != base_offset) {
        scan.header_problem =
            std::format("header base offset {} does not match the file name", base);
    } else {
        scan.header_valid = true;
        scan.created_ms = created;
        scan.follows_gap = (flags & storage::kSegmentFlagFollowsGap) != 0;
    }
}

// Whether the segment at `path` has a valid header declaring a repair gap.
// Read before the batches, so a scan never visits records past a gap that
// is not declared.
Result<bool> declares_gap(io::FileSystem& fs, const fs::path& path, std::uint64_t base_offset) {
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    Bytes header;
    RIVET_TRY(read_into(*file, 0, storage::kSegmentHeaderSize, header));
    if (header.size() < storage::kSegmentHeaderSize) {
        return false;
    }
    SegmentScan probe;
    check_header(header, base_offset, probe);
    return probe.header_valid && probe.follows_gap;
}

// The first position after `from` where a checksum-valid batch starts, if any.
Result<std::optional<std::uint64_t>> find_valid_batch_after(const io::File& file,
                                                            std::uint64_t size,
                                                            std::uint64_t from) {
    constexpr auto kFirstMagicByte = static_cast<std::byte>(record::kBatchMagic & 0xFFU);
    Bytes window;
    Bytes candidate;
    for (std::uint64_t pos = from + 1; pos + kBatchHeaderSize <= size;) {
        RIVET_TRY(read_into(
            file, pos, static_cast<std::size_t>(std::min<std::uint64_t>(kSearchWindow, size - pos)),
            window));
        if (window.empty()) {
            break;
        }
        for (std::size_t i = 0; i < window.size(); ++i) {
            if (window[i] != kFirstMagicByte) {
                continue;
            }
            const std::uint64_t at = pos + i;
            if (at + kBatchHeaderSize > size) {
                return std::optional<std::uint64_t>();
            }
            RIVET_TRY(read_into(file, at, kBatchHeaderSize, candidate));
            const auto header = record::decode_batch_header(
                candidate, record::BatchLimits::kMaxBatchBytesCap, ErrorCode::corrupt_data);
            if (!header.ok() || header->batch_length > size - at) {
                continue;
            }
            RIVET_TRY(read_into(file, at, header->batch_length, candidate));
            if (candidate.size() == header->batch_length
                && record::verify_batch_checksum(candidate, *header, ErrorCode::corrupt_data)
                       .ok()) {
                return std::optional<std::uint64_t>(at);
            }
        }
        pos += window.size();
    }
    return std::optional<std::uint64_t>();
}

// Compares a decoded index with the batch boundaries the scan found.
std::optional<std::string> index_disagreement(const storage::OffsetIndex& index,
                                              const SegmentScan& scan) {
    std::map<std::uint64_t, const SegmentScan::BatchStart*> starts;
    for (const auto& s : scan.batch_starts) {
        starts.emplace(s.base_offset, &s);
    }
    const auto& entries = index.entries();
    if (entries.empty() || entries.front().relative_offset != 0
        || entries.front().position != kSegmentHeaderSize) {
        return "the first batch is not indexed";
    }
    for (std::size_t i = 0; i < entries.size(); ++i) {
        const auto& e = entries[i];
        const auto it = starts.find(scan.base_offset + e.relative_offset);
        if (it == starts.end() || it->second->position != e.position) {
            return std::format("entry {} points at offset {} position {}, where no batch starts", i,
                               scan.base_offset + e.relative_offset, e.position);
        }
        if (it->second->running_max_timestamp_ms != e.max_timestamp_ms) {
            return std::format("entry {} records max timestamp {}, the log says {}", i,
                               e.max_timestamp_ms, it->second->running_max_timestamp_ms);
        }
    }
    return std::nullopt;
}

IndexState check_index(io::FileSystem& fs, const fs::path& root, const fs::path& rel_dir,
                       const SegmentScan& scan, std::vector<Finding>& findings) {
    const fs::path idx_rel = rel_dir / storage::index_file_name(scan.base_offset);
    const auto present = fs.exists(root / idx_rel);
    if (!present.ok() || !*present) {
        findings.push_back({Severity::warning, rel(idx_rel),
                            "index missing; startup rebuilds it with a full scan"});
        return IndexState::missing;
    }
    const std::uint64_t max_bytes =
        storage::kIndexHeaderSize
        + storage::kIndexEntrySize * (scan.file_size / kBatchHeaderSize + 1);
    const auto bytes = io::read_file(fs, root / idx_rel, max_bytes);
    if (!bytes.ok()) {
        findings.push_back(
            {Severity::warning, rel(idx_rel),
             "index unreadable (" + bytes.error().to_string() + "); startup rebuilds it"});
        return IndexState::rejected;
    }
    const auto index = storage::OffsetIndex::decode(*bytes, scan.base_offset,
                                                    static_cast<std::uint32_t>(scan.file_size),
                                                    storage::kDefaultIndexIntervalBytes);
    if (!index.ok()) {
        findings.push_back(
            {Severity::warning, rel(idx_rel),
             "index rejected (" + index.error().message() + "); startup rebuilds it"});
        return IndexState::rejected;
    }
    if (const auto problem = index_disagreement(*index, scan)) {
        findings.push_back({Severity::warning, rel(idx_rel),
                            "index passes its checksums but disagrees with the log (" + *problem
                                + "); startup rebuilds it"});
        return IndexState::disagrees;
    }
    return IndexState::valid;
}

}  // namespace

std::optional<std::uint64_t> parse_index_file_name(std::string_view name) {
    if (!name.ends_with(".idx")) {
        return std::nullopt;
    }
    std::string as_log(name.substr(0, name.size() - 4));
    as_log += ".log";
    return storage::parse_segment_file_name(as_log);
}

std::string_view to_string(Severity severity) noexcept {
    return severity == Severity::error ? "error" : "warning";
}

record::BatchLimits format_limits() noexcept {
    using L = record::BatchLimits;
    record::BatchLimits l;
    l.max_batch_bytes = L::kMaxBatchBytesCap;
    l.max_records = L::kMaxRecordsCap;
    l.max_value_bytes = L::kMaxValueBytesCap;
    l.max_key_bytes = L::kMaxShortFieldCap;
    l.max_headers = L::kMaxHeadersCap;
    l.max_header_name_bytes = L::kMaxShortFieldCap;
    l.max_header_value_bytes = L::kMaxShortFieldCap;
    l.max_metadata_bytes = L::kMaxMetadataBytesCap;
    l.max_uncompressed_bytes = L::kMaxUncompressedBytesCap;
    return l;
}

Result<SegmentScan> scan_segment(io::FileSystem& fs, const fs::path& path,
                                 std::uint64_t base_offset, const BatchVisitor* visitor) {
    SegmentScan scan;
    scan.name = path.filename().string();
    scan.base_offset = base_offset;
    scan.next_offset = base_offset;
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(scan.file_size, file->size());

    Bytes buf;
    if (scan.file_size < kSegmentHeaderSize) {
        scan.header_problem = std::format("file is {} bytes, shorter than the {}-byte header",
                                          scan.file_size, kSegmentHeaderSize);
    } else {
        RIVET_TRY(read_into(*file, 0, kSegmentHeaderSize, buf));
        check_header(buf, base_offset, scan);
    }
    if (!scan.header_valid) {
        if (!scan.unsupported_version) {
            RIVET_ASSIGN_OR_RETURN(scan.valid_batch_after,
                                   find_valid_batch_after(*file, scan.file_size, 0));
        }
        return scan;
    }

    const record::BatchLimits limits = format_limits();
    std::uint64_t pos = kSegmentHeaderSize;
    std::optional<std::int64_t> running_max;
    const auto stop = [&](std::string why) {
        scan.damage = std::move(why);
        scan.damage_position = pos;
    };
    while (pos < scan.file_size) {
        RIVET_TRY(read_into(*file, pos, kBatchHeaderSize, buf));
        if (buf.size() < kBatchHeaderSize) {
            stop(std::format("incomplete batch header ({} bytes)", scan.file_size - pos));
            break;
        }
        const Result<BatchHeader> header = record::decode_batch_header(
            buf, record::BatchLimits::kMaxBatchBytesCap, ErrorCode::corrupt_data);
        if (!header.ok()) {
            stop("invalid batch header: " + header.error().message());
            break;
        }
        if (header->base_offset != scan.next_offset) {
            stop(std::format("batch has base offset {}, expected {}", header->base_offset,
                             scan.next_offset));
            break;
        }
        if (header->batch_length > scan.file_size - pos) {
            stop(std::format("batch declares {} bytes but only {} remain", header->batch_length,
                             scan.file_size - pos));
            break;
        }
        RIVET_TRY(read_into(*file, pos, header->batch_length, buf));
        if (buf.size() != header->batch_length) {
            stop("batch shorter than declared (file changed while reading?)");
            break;
        }
        if (Result<BatchHeader> valid =
                record::validate_batch(buf, limits, ErrorCode::corrupt_data);
            !valid.ok()) {
            stop(valid.error().message());
            break;
        }
        const std::int64_t max_so_far = running_max
                                            ? std::max(*running_max, header->max_timestamp_ms)
                                            : header->max_timestamp_ms;
        running_max = max_so_far;
        scan.batch_starts.push_back({header->base_offset, pos, max_so_far});
        ++scan.batches;
        scan.records += header->record_count;
        scan.next_offset = header->next_offset();
        if (visitor != nullptr) {
            RIVET_ASSIGN_OR_RETURN(const bool more, (*visitor)(pos, *header, buf));
            if (!more) {
                pos += header->batch_length;
                scan.valid_end = pos;
                scan.stopped_by_visitor = true;
                return scan;
            }
        }
        pos += header->batch_length;
    }
    scan.valid_end = scan.damage_position.value_or(scan.file_size);
    if (!scan.damage.empty()) {
        RIVET_ASSIGN_OR_RETURN(scan.valid_batch_after,
                               find_valid_batch_after(*file, scan.file_size, scan.valid_end));
    }
    return scan;
}

Result<PartitionScan> scan_partition(io::FileSystem& fs, const fs::path& root,
                                     const fs::path& rel_dir, const PartitionScanOptions& options,
                                     std::vector<Finding>& findings, const BatchVisitor* visitor) {
    PartitionScan out;
    auto names = fs.list_directory(root / rel_dir);
    if (!names.ok()) {
        if (names.code() != ErrorCode::not_found) {
            return std::move(names).error();
        }
        out.exists = false;
        out.recovers = false;
        findings.push_back({Severity::error, rel(rel_dir),
                            "partition directory is missing; the partition would fail at startup"});
        return out;
    }

    std::vector<std::uint64_t> bases;
    std::vector<std::uint64_t> index_bases;
    std::vector<std::uint64_t> checkpoint_bases;
    for (const std::string& name : *names) {
        const fs::path path = rel_dir / name;
        if (name == storage::kRepairIntentName) {
            out.repair_pending = true;
            out.recovers = false;
            findings.push_back({Severity::error, rel(path),
                                "an interrupted repair is pending; the partition would fail at "
                                "startup until rivet-admin repair --apply finishes it"});
        } else if (name.ends_with(".deleted") || name.ends_with(".tmp")) {
            findings.push_back({Severity::warning, rel(path),
                                "leftover of an interrupted segment removal or atomic write; "
                                "startup removes it"});
        } else if (const auto base = storage::parse_segment_file_name(name)) {
            bases.push_back(*base);
        } else if (const auto idx = parse_index_file_name(name)) {
            index_bases.push_back(*idx);
        } else if (const auto ckp = storage::parse_checkpoint_file_name(name)) {
            checkpoint_bases.push_back(*ckp);
        } else {
            findings.push_back({Severity::warning, rel(path), "unknown file; startup ignores it"});
        }
    }
    std::sort(bases.begin(), bases.end());
    for (const std::uint64_t b : index_bases) {
        if (!std::binary_search(bases.begin(), bases.end(), b)) {
            findings.push_back({Severity::warning, rel(rel_dir / storage::index_file_name(b)),
                                "index without a segment; startup removes it"});
        }
    }
    // The active segment's recovery checkpoint (ADR 0007), read with the
    // storage codec: startup trusts what it records as durable, so damage
    // there would fail the partition rather than be truncated.
    std::optional<storage::RecoveryCheckpoint> checkpoint;
    for (const std::uint64_t b : checkpoint_bases) {
        const fs::path path = rel_dir / storage::checkpoint_file_name(b);
        if (bases.empty() || b != bases.back()) {
            findings.push_back({Severity::warning, rel(path),
                                "recovery checkpoint of a segment that is not the active one; "
                                "startup removes it"});
            continue;
        }
        RIVET_ASSIGN_OR_RETURN(const Bytes bytes,
                               io::read_file(fs, root / path, storage::kMaxCheckpointBytes));
        Result<storage::RecoveryCheckpoint> decoded = storage::decode_recovery_checkpoint(bytes, b);
        if (!decoded.ok()) {
            findings.push_back({Severity::warning, rel(path),
                                "recovery checkpoint is invalid (" + decoded.error().message()
                                    + "); startup removes it and scans the segment in full"});
        } else if (!decoded->index.empty()) {
            checkpoint = std::move(decoded).value();
        }
    }
    if (bases.empty()) {
        return out;  // never written; startup creates segment 0
    }
    out.log_start_offset = bases.front();

    for (std::size_t i = 0; i < bases.size(); ++i) {
        const bool active = i + 1 == bases.size();
        const fs::path seg_rel = rel_dir / storage::segment_file_name(bases[i]);
        if (!active && bases[i + 1] <= options.first_offset) {
            continue;  // every offset in it is below the range of interest
        }
        if (!out.segments.empty() && out.segments.back().next_offset != bases[i] && out.recovers) {
            const std::uint64_t previous_end = out.segments.back().next_offset;
            bool declared = false;
            if (bases[i] > previous_end) {
                RIVET_ASSIGN_OR_RETURN(declared, declares_gap(fs, root / seg_rel, bases[i]));
            }
            if (declared) {
                out.gaps.push_back(DeclaredGap{.begin = previous_end, .end = bases[i]});
            } else {
                findings.push_back(
                    {Severity::error, rel(seg_rel),
                     std::format("segment starts at offset {} but the previous one ends at {}{}; "
                                 "the partition would fail at startup",
                                 bases[i], previous_end,
                                 bases[i] > previous_end
                                     ? " and does not declare a repair gap (a segment file is "
                                       "missing?)"
                                     : " (segments overlap)")});
                out.recovers = false;
                if (options.stop_at_damage) {
                    break;
                }
            }
        }
        RIVET_ASSIGN_OR_RETURN(SegmentScan scan,
                               scan_segment(fs, root / seg_rel, bases[i], visitor));
        const auto damage_at = scan.damage_position;
        if (scan.unsupported_version) {
            findings.push_back({Severity::error, rel(seg_rel),
                                scan.header_problem + "; the partition would fail at startup"});
            out.recovers = false;
        } else if (!active) {
            if (!scan.header_valid) {
                findings.push_back({Severity::error, rel(seg_rel),
                                    "sealed segment header is damaged: " + scan.header_problem, 0});
                out.recovers = false;
            } else if (!scan.damage.empty()) {
                findings.push_back({Severity::error, rel(seg_rel),
                                    "sealed segment is damaged: " + scan.damage, damage_at});
                out.recovers = false;
            } else if (scan.file_size > 0xFFFFFFFFULL) {
                findings.push_back({Severity::error, rel(seg_rel), "sealed segment is too large"});
                out.recovers = false;
            } else if (scan.batches == 0) {
                findings.push_back(
                    {Severity::error, rel(seg_rel), "sealed segment contains no batches"});
                out.recovers = false;
            } else if (options.check_indexes && !scan.stopped_by_visitor) {
                scan.index = check_index(fs, root, rel_dir, scan, findings);
            }
        } else if (!scan.header_valid) {
            if (scan.valid_batch_after) {
                findings.push_back(
                    {Severity::error, rel(seg_rel),
                     std::format("active segment header is damaged ({}) but a valid batch exists "
                                 "at position {}; the partition would fail at startup",
                                 scan.header_problem, *scan.valid_batch_after),
                     0});
                out.recovers = false;
            } else {
                findings.push_back(
                    {Severity::warning, rel(seg_rel),
                     std::format("interrupted segment creation ({}); startup rewrites the header "
                                 "and discards {} bytes",
                                 scan.header_problem, scan.file_size),
                     0});
            }
        } else if (checkpoint && scan.file_size < checkpoint->durable_size) {
            findings.push_back(
                {Severity::error, rel(seg_rel),
                 std::format("active segment is {} bytes, shorter than the {} bytes its recovery "
                             "checkpoint records as durable; the partition would fail at startup",
                             scan.file_size, checkpoint->durable_size)});
            out.recovers = false;
        } else if (checkpoint && damage_at && *damage_at < checkpoint->index.back().position) {
            // Startup resumes from the last checkpointed batch and never
            // scans this far back; the fetch path finds it.
            findings.push_back(
                {Severity::error, rel(seg_rel),
                 std::format("damage before the last batch the recovery checkpoint indexes "
                             "(position {}): {}; startup does not scan it, so the partition "
                             "starts and fails when the damaged batch is read",
                             checkpoint->index.back().position, scan.damage),
                 damage_at});
        } else if (checkpoint && damage_at && *damage_at < checkpoint->durable_size
                   && !scan.valid_batch_after) {
            findings.push_back(
                {Severity::error, rel(seg_rel),
                 std::format("damage inside the {} bytes the recovery checkpoint records as "
                             "durable: {}; the partition would fail at startup",
                             checkpoint->durable_size, scan.damage),
                 damage_at});
            out.recovers = false;
        } else if (checkpoint && damage_at && *damage_at < checkpoint->durable_size) {
            findings.push_back(
                {Severity::error, rel(seg_rel),
                 std::format("mid-log corruption: {}; a valid batch follows at position {}; "
                             "the partition would fail at startup",
                             scan.damage, *scan.valid_batch_after),
                 damage_at});
            out.recovers = false;
        } else if (checkpoint
                   && !std::any_of(scan.batch_starts.begin(), scan.batch_starts.end(),
                                   [&](const SegmentScan::BatchStart& b) {
                                       return b.position == checkpoint->durable_size
                                              && b.base_offset == checkpoint->next_offset;
                                   })
                   && !(scan.valid_end == checkpoint->durable_size
                        && scan.next_offset == checkpoint->next_offset)) {
            findings.push_back(
                {Severity::error, rel(seg_rel),
                 std::format("the recovery checkpoint records offsets up to {} as durable at "
                             "position {}, which the segment does not match; the partition would "
                             "fail at startup",
                             checkpoint->next_offset, checkpoint->durable_size)});
            out.recovers = false;
        } else if (!scan.damage.empty()) {
            if (scan.valid_batch_after) {
                findings.push_back(
                    {Severity::error, rel(seg_rel),
                     std::format("mid-log corruption: {}; a valid batch follows at position {}; "
                                 "the partition would fail at startup",
                                 scan.damage, *scan.valid_batch_after),
                     damage_at});
                out.recovers = false;
            } else {
                findings.push_back({Severity::warning, rel(seg_rel),
                                    std::format("torn tail: {}; startup truncates {} bytes",
                                                scan.damage, scan.file_size - scan.valid_end),
                                    damage_at});
            }
        }
        out.records += scan.records;
        out.bytes += scan.valid_end;
        const bool stop = scan.stopped_by_visitor || (options.stop_at_damage && !out.recovers);
        out.segments.push_back(std::move(scan));
        if (stop) {
            break;
        }
    }
    out.log_end_offset =
        out.segments.empty() ? out.log_start_offset : out.segments.back().next_offset;
    return out;
}

}  // namespace rivet::operations
