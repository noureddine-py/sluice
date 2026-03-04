#include "storage/repair.hpp"

#include <algorithm>
#include <format>
#include <map>
#include <memory>

#include "base/crc32c.hpp"
#include "base/try.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;
using record::BatchHeader;

constexpr std::size_t kCopyChunkBytes = 1U << 20U;

// A maximal sequence of valid batches with contiguous offsets.
struct Run {
    ByteRange bytes{};
    std::uint64_t base = 0;
    std::uint64_t next = 0;
    std::optional<std::int64_t> first_timestamp_ms{};
};

struct SegmentAnalysis {
    std::uint64_t base = 0;  // from the file name
    std::uint64_t size = 0;
    bool last = false;
    std::optional<SegmentHeader> header{};  // when valid
    bool header_damaged = false;
    std::vector<Run> runs{};
    std::vector<RepairDamage> damage{};
    // The segment is left to startup unchanged: an active segment with no
    // valid data that startup re-creates, or one with only a torn tail.
    bool startup_recreates = false;
    // Active segment only: its valid recovery checkpoint (ADR 0007), a torn
    // tail startup would truncate, an offset the repaired log must reach
    // because the checkpoint recorded it as durable, and whether the
    // checkpoint disagrees with the segment and must go.
    std::optional<RecoveryCheckpoint> checkpoint{};
    std::optional<ByteRange> torn_tail{};
    std::optional<std::uint64_t> horizon{};
    bool remove_checkpoint = false;
};

// One segment of the repaired partition, in offset order.
struct Piece {
    std::uint64_t base = 0;
    std::uint64_t next = 0;
    bool existing = false;  // the original file, kept in place
    bool modified = false;  // existing, but truncated or its header rewritten
    std::size_t step = 0;   // create_segment step index, for new pieces
    std::optional<SegmentHeader> existing_header{};
};

Result<std::uint32_t> crc_of_range(const io::File& file, ByteRange range) {
    std::uint32_t crc = 0;
    Bytes buffer;
    for (std::uint64_t at = range.begin; at < range.end;) {
        const auto n =
            static_cast<std::size_t>(std::min<std::uint64_t>(kCopyChunkBytes, range.end - at));
        buffer.resize(n);
        RIVET_TRY(io::read_exact(file, at, buffer, ErrorCode::io_error));
        crc = crc32c_extend(crc, buffer);
        at += n;
    }
    return crc;
}

Result<std::optional<BatchHeader>> valid_batch_at(const io::File& file, std::uint64_t size,
                                                  std::uint64_t position) {
    if (position + record::kBatchHeaderSize > size) {
        return std::optional<BatchHeader>();
    }
    Bytes head(record::kBatchHeaderSize);
    RIVET_TRY(io::read_exact(file, position, head, ErrorCode::io_error));
    const Result<BatchHeader> header =
        record::decode_batch_header(head, kScanBatchLimit, ErrorCode::corrupt_data);
    if (!header.ok() || header->batch_length > size - position) {
        return std::optional<BatchHeader>();
    }
    Bytes whole(header->batch_length);
    RIVET_TRY(io::read_exact(file, position, whole, ErrorCode::io_error));
    if (!record::verify_batch_checksum(whole, *header, ErrorCode::corrupt_data).ok()) {
        return std::optional<BatchHeader>();
    }
    return std::optional<BatchHeader>(*header);
}

// Splits the batches of one segment into runs separated by damage, using the
// same scan and resynchronising search as recovery.
Status analyze_batches(const io::File& file, SegmentAnalysis& seg, std::uint64_t position,
                       std::uint64_t expected, std::vector<std::string>& unrepairable,
                       std::vector<std::string>& notes) {
    const std::string name = segment_file_name(seg.base);
    for (;;) {
        RIVET_ASSIGN_OR_RETURN(const ScanOutcome out,
                               scan_batches(file, seg.size, position, expected, nullptr));
        if (out.batches > 0) {
            seg.runs.push_back(Run{.bytes = {position, out.end_position},
                                   .base = expected,
                                   .next = out.next_offset,
                                   .first_timestamp_ms = out.first_timestamp_ms});
        }
        if (out.invalid_reason.empty()) {
            return {};
        }
        const std::uint64_t at = out.end_position;
        // A valid batch at the expected position whose offsets jump forward:
        // offsets are missing but no bytes are damaged.
        RIVET_ASSIGN_OR_RETURN(const std::optional<BatchHeader> here,
                               valid_batch_at(file, seg.size, at));
        if (here && here->base_offset > out.next_offset) {
            position = at;
            expected = here->base_offset;
            continue;
        }
        RIVET_ASSIGN_OR_RETURN(
            const std::optional<FoundBatch> found,
            find_batch_after(file, seg.size, at, out.next_offset, kSegmentHeaderSize));
        if (found) {
            seg.damage.push_back(RepairDamage{
                .segment = seg.base, .bytes = {at, found->position}, .reason = out.invalid_reason});
            position = found->position;
            expected = found->header.base_offset;
            continue;
        }
        if (!seg.last) {
            // Damage that runs to the end of a sealed segment. The offsets it
            // held end where the next segment begins.
            seg.damage.push_back(RepairDamage{
                .segment = seg.base, .bytes = {at, seg.size}, .reason = out.invalid_reason});
            return {};
        }
        // The active segment: with nothing valid after the damage this is a
        // torn tail, which startup truncates. Recovery calls it mid-log
        // corruption if *any* valid batch follows, even one with earlier
        // offsets; then the extent of the loss cannot be known.
        RIVET_ASSIGN_OR_RETURN(const std::optional<FoundBatch> stale,
                               find_batch_after(file, seg.size, at));
        if (!stale && seg.checkpoint && at < seg.checkpoint->durable_size) {
            // Synced before the checkpoint was written: not a torn write, and
            // startup refuses the partition. The records up to the
            // checkpoint's offset were durable, so the log must reach it.
            seg.damage.push_back(RepairDamage{
                .segment = seg.base,
                .bytes = {at, seg.size},
                .reason = std::format("{} (inside the {} bytes the recovery checkpoint records as "
                                      "durable)",
                                      out.invalid_reason, seg.checkpoint->durable_size)});
            seg.horizon = seg.checkpoint->next_offset;
            return {};
        }
        if (!stale) {
            seg.torn_tail = ByteRange{at, seg.size};
            notes.push_back(
                std::format("{}: torn tail of {} bytes at position {}; startup truncates it ({})",
                            name, seg.size - at, at, out.invalid_reason));
            return {};
        }
        unrepairable.push_back(std::format(
            "{}: damage at position {} ({}) is followed only by a batch with earlier offsets "
            "(offset {} at position {}), so the records lost cannot be determined",
            name, at, out.invalid_reason, stale->header.base_offset, stale->position));
        return {};
    }
}

// The active segment's recovery checkpoint if it is valid and covers any
// batch; startup removes an invalid one and ignores an empty one.
Result<std::optional<RecoveryCheckpoint>> load_checkpoint(io::FileSystem& fs, const fs::path& dir,
                                                          std::uint64_t base) {
    const fs::path path = dir / checkpoint_file_name(base);
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(path));
    if (!exists) {
        return std::optional<RecoveryCheckpoint>();
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes bytes, io::read_file(fs, path, kMaxCheckpointBytes));
    Result<RecoveryCheckpoint> decoded = decode_recovery_checkpoint(bytes, base);
    if (!decoded.ok() || decoded->index.empty()) {
        return std::optional<RecoveryCheckpoint>();
    }
    return std::optional<RecoveryCheckpoint>(std::move(decoded).value());
}

// After the active segment has been analysed: a segment shorter than its
// checkpoint's durable prefix lost durable records (the log must still reach
// the checkpoint's offset), and a checkpoint whose prefix does not end on a
// batch boundary at the recorded offset makes startup fail and must be
// removed.
Status check_checkpoint(const io::File& file, SegmentAnalysis& seg,
                        std::vector<std::string>& notes) {
    if (!seg.checkpoint || seg.horizon) {
        return {};  // none, or already handled as damage inside its prefix
    }
    const RecoveryCheckpoint& c = *seg.checkpoint;
    const std::string name = segment_file_name(seg.base);
    if (seg.size < c.durable_size) {
        seg.horizon = c.next_offset;
        seg.remove_checkpoint = true;
        notes.push_back(std::format(
            "{}: is {} bytes, shorter than the {} bytes its recovery checkpoint records as "
            "durable; offsets up to {} must not be reused",
            name, seg.size, c.durable_size, c.next_offset));
        return {};
    }
    bool boundary = std::any_of(seg.runs.begin(), seg.runs.end(), [&](const Run& run) {
        return run.bytes.end == c.durable_size && run.next == c.next_offset;
    });
    if (!boundary) {
        RIVET_ASSIGN_OR_RETURN(const std::optional<BatchHeader> at,
                               valid_batch_at(file, seg.size, c.durable_size));
        boundary = at && at->base_offset == c.next_offset;
    }
    if (!boundary) {
        seg.remove_checkpoint = true;
        seg.horizon = c.next_offset;
        notes.push_back(std::format(
            "{}: its recovery checkpoint (offset {} at position {}) does not match the segment; "
            "it is removed so startup scans in full",
            name, c.next_offset, c.durable_size));
    }
    return {};
}

Result<SegmentAnalysis> analyze_segment(io::FileSystem& fs, const fs::path& dir, std::uint64_t base,
                                        bool last, std::vector<std::string>& unrepairable,
                                        std::vector<std::string>& notes) {
    const std::string name = segment_file_name(base);
    SegmentAnalysis seg{.base = base, .last = last};
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(dir / name, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(seg.size, file->size());
    if (last) {
        RIVET_ASSIGN_OR_RETURN(seg.checkpoint, load_checkpoint(fs, dir, base));
    }
    if (seg.size > kMaxSegmentBytes + record::BatchLimits::kMaxBatchBytesCap) {
        unrepairable.push_back(std::format("{}: size {} exceeds the format limit", name, seg.size));
        return seg;
    }

    if (seg.size >= kSegmentHeaderSize) {
        Result<SegmentHeader> header = read_segment_header(*file, base);
        if (header.ok()) {
            seg.header = *header;
        } else if (header.code() == ErrorCode::unsupported_format) {
            unrepairable.push_back(header.error().message());
            return seg;
        } else {
            seg.header_damaged = true;
            // Only the header is damaged if the first batch is intact.
            RIVET_ASSIGN_OR_RETURN(const std::optional<BatchHeader> first,
                                   valid_batch_at(*file, seg.size, kSegmentHeaderSize));
            if (first && first->base_offset == base) {
                seg.damage.push_back(RepairDamage{.segment = base,
                                                  .bytes = {0, kSegmentHeaderSize},
                                                  .reason = header.error().message()});
                RIVET_TRY(
                    analyze_batches(*file, seg, kSegmentHeaderSize, base, unrepairable, notes));
                return seg;
            }
        }
    }

    if (!seg.header) {
        // No usable header and no intact first batch: the damage starts at
        // the beginning of the file and runs to the first valid batch.
        RIVET_ASSIGN_OR_RETURN(const std::optional<FoundBatch> found,
                               find_batch_after(*file, seg.size, 0, base, kSegmentHeaderSize));
        const std::string reason =
            seg.size < kSegmentHeaderSize
                ? std::format("file is {} bytes, shorter than a segment header", seg.size)
                : "segment header is damaged";
        if (!found) {
            if (last) {
                notes.push_back(std::format(
                    "{}: {} and holds no valid batch; startup re-creates it", name, reason));
                seg.startup_recreates = true;
                return seg;
            }
            seg.damage.push_back(
                RepairDamage{.segment = base, .bytes = {0, seg.size}, .reason = reason});
            return seg;
        }
        seg.damage.push_back(
            RepairDamage{.segment = base, .bytes = {0, found->position}, .reason = reason});
        RIVET_TRY(analyze_batches(*file, seg, found->position, found->header.base_offset,
                                  unrepairable, notes));
        return seg;
    }
    RIVET_TRY(analyze_batches(*file, seg, kSegmentHeaderSize, base, unrepairable, notes));
    RIVET_TRY(check_checkpoint(*file, seg, notes));
    return seg;
}

std::string range_text(std::uint64_t begin, std::uint64_t end) {
    return std::format("[{}, {})", begin, end);
}

// Turns the per-segment analyses into the repaired layout and the steps that
// produce it.
Status assemble(io::FileSystem& fs, const fs::path& dir,
                const std::vector<SegmentAnalysis>& segments, const std::vector<std::string>& names,
                PartitionRepairPlan& plan) {
    // Derived files (index, recovery checkpoint) that a changed segment
    // must not keep.
    const auto has_index = [&](std::uint64_t base) {
        return std::find(names.begin(), names.end(), index_file_name(base)) != names.end()
               || std::find(names.begin(), names.end(), checkpoint_file_name(base)) != names.end();
    };
    // Offsets never go backwards: the repaired log must reach past every
    // offset the old one held or a checkpoint recorded as durable.
    std::uint64_t horizon = 0;
    for (const SegmentAnalysis& seg : segments) {
        horizon = std::max({horizon, seg.base, seg.horizon.value_or(0)});
        for (const Run& run : seg.runs) {
            horizon = std::max(horizon, run.next);
        }
    }
    // If an empty segment will follow the last one, the last one becomes
    // sealed: a torn tail startup would have truncated, or an unusable
    // active segment startup would have re-created, must be cut now.
    std::vector<SegmentAnalysis> adjusted(segments.begin(), segments.end());
    {
        SegmentAnalysis& last = adjusted.back();
        const std::uint64_t last_next = last.runs.empty() ? last.base : last.runs.back().next;
        if (horizon > last_next) {
            if (last.startup_recreates) {
                last.startup_recreates = false;
                last.runs.clear();
                last.damage.push_back(RepairDamage{
                    .segment = last.base,
                    .bytes = {0, last.size},
                    .reason = "active segment without valid data, followed by the segment that "
                              "keeps offsets from going backwards"});
            } else if (last.torn_tail) {
                last.damage.push_back(
                    RepairDamage{.segment = last.base,
                                 .bytes = *last.torn_tail,
                                 .reason = "torn tail of a segment that the repair seals"});
            }
        }
    }
    std::vector<RepairStep> quarantines;
    std::vector<RepairStep> creates;
    std::vector<RepairStep> replacements;  // create_segment with target == source
    std::vector<RepairStep> rewrites;
    std::vector<RepairStep> truncations;
    std::vector<RepairStep> removals;
    std::vector<RepairStep> index_removals;
    std::vector<Piece> pieces;
    // Where each new piece's create_segment step lives: (vector, index).
    struct CreateRef {
        bool replacement = false;
        std::size_t index = 0;
    };
    std::vector<CreateRef> create_refs;

    std::map<std::uint64_t, bool> existing_names;
    for (const SegmentAnalysis& seg : adjusted) {
        existing_names[seg.base] = true;
    }

    for (const SegmentAnalysis& seg : adjusted) {
        // Unchanged: nothing damaged and the batches form one run (a forward
        // jump in offsets inside a segment splits it even without damage).
        if (seg.startup_recreates
            || (seg.damage.empty() && !seg.header_damaged && seg.runs.size() <= 1)) {
            const std::uint64_t next = seg.runs.empty() ? seg.base : seg.runs.back().next;
            pieces.push_back(Piece{
                .base = seg.base, .next = next, .existing = true, .existing_header = seg.header});
            if (seg.remove_checkpoint) {
                index_removals.push_back(
                    RepairStep{.action = RepairAction::remove_index, .target = seg.base});
            }
            continue;
        }
        RIVET_ASSIGN_OR_RETURN(const auto file,
                               fs.open(dir / segment_file_name(seg.base), io::OpenMode::read_only));
        for (const RepairDamage& d : seg.damage) {
            plan.damage.push_back(d);
            RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, crc_of_range(*file, d.bytes));
            quarantines.push_back(RepairStep{.action = RepairAction::quarantine,
                                             .source = seg.base,
                                             .target = seg.base,
                                             .bytes = d.bytes,
                                             .crc = crc});
        }
        const std::int64_t source_created = seg.header ? seg.header->created_ms : 0;
        const auto created_for = [&](const Run& run) {
            return seg.header ? source_created : run.first_timestamp_ms.value_or(0);
        };
        std::size_t first_new_run = 0;
        bool keep_original = false;
        if (!seg.runs.empty() && seg.runs.front().bytes.begin == kSegmentHeaderSize) {
            // The first run stays in the original file.
            keep_original = true;
            first_new_run = 1;
            const Run& run = seg.runs.front();
            Piece piece{.base = seg.base,
                        .next = run.next,
                        .existing = true,
                        .existing_header = seg.header};
            if (seg.header_damaged) {
                piece.modified = true;
                piece.existing_header.reset();  // rewritten below with the right flags
                rewrites.push_back(RepairStep{
                    .action = RepairAction::rewrite_header,
                    .target = seg.base,
                    .header = SegmentHeader{.base_offset = seg.base,
                                            .created_ms = run.first_timestamp_ms.value_or(0)}});
            }
            if (run.bytes.end < seg.size) {
                piece.modified = true;
                truncations.push_back(RepairStep{.action = RepairAction::truncate,
                                                 .target = seg.base,
                                                 .bytes = {0, run.bytes.end}});
                if (has_index(seg.base)) {
                    index_removals.push_back(
                        RepairStep{.action = RepairAction::remove_index, .target = seg.base});
                }
            }
            pieces.push_back(piece);
        }
        bool original_replaced = false;
        for (std::size_t i = first_new_run; i < seg.runs.size(); ++i) {
            const Run& run = seg.runs[i];
            if (run.base != seg.base && existing_names.contains(run.base)) {
                plan.unrepairable.push_back(std::format(
                    "{}: the batches at {} would become segment {}, which already exists "
                    "(overlapping segments)",
                    segment_file_name(seg.base), range_text(run.bytes.begin, run.bytes.end),
                    segment_file_name(run.base)));
                return {};
            }
            RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, crc_of_range(*file, run.bytes));
            RepairStep step{
                .action = RepairAction::create_segment,
                .source = seg.base,
                .target = run.base,
                .bytes = run.bytes,
                .header = SegmentHeader{.base_offset = run.base, .created_ms = created_for(run)},
                .crc = crc};
            const bool replacement = run.base == seg.base;
            original_replaced = original_replaced || replacement;
            create_refs.push_back(
                CreateRef{.replacement = replacement,
                          .index = replacement ? replacements.size() : creates.size()});
            (replacement ? replacements : creates).push_back(step);
            pieces.push_back(
                Piece{.base = run.base, .next = run.next, .step = create_refs.size() - 1});
        }
        if (!keep_original) {
            if (!original_replaced) {
                removals.push_back(
                    RepairStep{.action = RepairAction::remove_segment, .target = seg.base});
            }
            if (has_index(seg.base)) {
                index_removals.push_back(
                    RepairStep{.action = RepairAction::remove_index, .target = seg.base});
            }
        }
    }

    if (pieces.empty() || pieces.back().next < horizon) {
        create_refs.push_back(CreateRef{.replacement = false, .index = creates.size()});
        creates.push_back(RepairStep{.action = RepairAction::create_segment,
                                     .source = horizon,
                                     .target = horizon,
                                     .bytes = {0, 0},
                                     .header = SegmentHeader{.base_offset = horizon},
                                     .crc = 0});
        if (existing_names.contains(horizon)) {
            plan.unrepairable.push_back(std::format(
                "segment {} would be needed as an empty active segment but already exists",
                segment_file_name(horizon)));
            return {};
        }
        pieces.push_back(Piece{.base = horizon, .next = horizon, .step = create_refs.size() - 1});
    }

    // Flags and gaps, now that the final order is known.
    plan.log_start_before = segments.front().base;
    plan.log_start_after = pieces.front().base;
    plan.log_end = pieces.back().next;
    for (std::size_t i = 0; i < pieces.size(); ++i) {
        Piece& piece = pieces[i];
        bool gap = false;
        if (i > 0) {
            const Piece& prev = pieces[i - 1];
            if (piece.base < prev.next) {
                plan.unrepairable.push_back(std::format(
                    "segment {} starts at offset {} but the segment before it ends at {} "
                    "(overlapping segments)",
                    segment_file_name(piece.base), piece.base, prev.next));
                return {};
            }
            gap = piece.base > prev.next;
            const bool already_declared = gap && piece.existing && !piece.modified && prev.existing
                                          && !prev.modified && piece.existing_header
                                          && piece.existing_header->follows_gap();
            if (gap && !already_declared) {
                const bool missing_file =
                    piece.existing && !piece.modified && prev.existing && !prev.modified;
                plan.gaps.push_back(RepairGap{
                    .begin = prev.next,
                    .end = piece.base,
                    .reason = missing_file
                                  ? std::format("no segment holds offsets {} (a segment file "
                                                "is missing)",
                                                range_text(prev.next, piece.base))
                                  : std::format("offsets {} were in damaged bytes",
                                                range_text(prev.next, piece.base))});
            }
        }
        const std::uint16_t flags = gap ? kSegmentFlagFollowsGap : 0;
        if (!piece.existing) {
            const CreateRef ref = create_refs[piece.step];
            RepairStep& step = ref.replacement ? replacements[ref.index] : creates[ref.index];
            step.header.flags = flags;
            continue;
        }
        if (piece.existing_header && (i == 0 || piece.existing_header->follows_gap() == gap)) {
            continue;  // header already right (the first segment's flag is irrelevant)
        }
        // Either the header was damaged (rewrite step exists) or the flag must change.
        const auto it = std::find_if(rewrites.begin(), rewrites.end(),
                                     [&](const RepairStep& s) { return s.target == piece.base; });
        if (it != rewrites.end()) {
            it->header.flags = flags;
        } else {
            rewrites.push_back(
                RepairStep{.action = RepairAction::rewrite_header,
                           .target = piece.base,
                           .header = SegmentHeader{.base_offset = piece.base,
                                                   .created_ms = piece.existing_header->created_ms,
                                                   .flags = flags}});
        }
    }

    for (auto* group : {&quarantines, &creates, &replacements, &rewrites, &truncations, &removals,
                        &index_removals}) {
        plan.steps.insert(plan.steps.end(), group->begin(), group->end());
    }
    return {};
}

}  // namespace

std::string_view to_string(RepairAction action) noexcept {
    switch (action) {
        case RepairAction::quarantine:
            return "quarantine";
        case RepairAction::create_segment:
            return "create_segment";
        case RepairAction::rewrite_header:
            return "rewrite_header";
        case RepairAction::truncate:
            return "truncate";
        case RepairAction::remove_segment:
            return "remove_segment";
        case RepairAction::remove_index:
            return "remove_index";
    }
    return "unknown";
}

std::string describe(const RepairStep& step) {
    const std::string source = segment_file_name(step.source);
    const std::string target = segment_file_name(step.target);
    switch (step.action) {
        case RepairAction::quarantine:
            return std::format("copy bytes {} of {} ({} bytes) to the quarantine directory",
                               range_text(step.bytes.begin, step.bytes.end), source,
                               step.bytes.size());
        case RepairAction::create_segment:
            if (step.bytes.size() == 0) {
                return std::format("create empty segment {}{}", target,
                                   step.header.follows_gap() ? " (follows a gap)" : "");
            }
            return std::format("{} {} from bytes {} of {}{}",
                               step.source == step.target ? "rewrite" : "create", target,
                               range_text(step.bytes.begin, step.bytes.end), source,
                               step.header.follows_gap() ? " (follows a gap)" : "");
        case RepairAction::rewrite_header:
            return std::format("rewrite the header of {}{}", target,
                               step.header.follows_gap() ? " (follows a gap)" : "");
        case RepairAction::truncate:
            return std::format("truncate {} to {} bytes", target, step.bytes.end);
        case RepairAction::remove_segment:
            return std::format("remove {}", target);
        case RepairAction::remove_index:
            return std::format(
                "remove the stale index and recovery checkpoint of {} (a fresh index is written "
                "at the end)",
                target);
    }
    return "unknown step";
}

std::uint64_t PartitionRepairPlan::lost_offsets() const noexcept {
    std::uint64_t total = log_start_after - log_start_before;
    for (const RepairGap& gap : gaps) {
        total += gap.end - gap.begin;
    }
    return total;
}

Result<PartitionRepairPlan> plan_partition_repair(io::FileSystem& fs, const fs::path& dir) {
    PartitionRepairPlan plan;
    // An interrupted repair is finished, not planned again: the directory is
    // in an intermediate state that only the recorded steps explain.
    Result<std::optional<RepairIntent>> intent = read_repair_intent(fs, dir);
    if (!intent.ok()) {
        if (intent.code() != ErrorCode::corrupt_data
            && intent.code() != ErrorCode::unsupported_format) {
            return std::move(intent).error();
        }
        plan.unrepairable.push_back(std::format(
            "an interrupted repair left an unreadable {} file ({}); restore the partition from "
            "a backup",
            kRepairIntentName, intent.error().message()));
        return plan;
    }
    if (std::optional<RepairIntent>& recorded = *intent; recorded.has_value()) {
        plan.interrupted = true;
        plan.quarantine = recorded->quarantine;
        plan.steps = std::move(recorded->steps);
        plan.notes.push_back(std::format(
            "an interrupted repair is pending ({} steps recorded, quarantine {}); applying "
            "finishes it",
            plan.steps.size(), plan.quarantine.string()));
        return plan;
    }
    RIVET_ASSIGN_OR_RETURN(const std::vector<std::string> names, fs.list_directory(dir));
    std::vector<std::uint64_t> bases;
    for (const std::string& name : names) {
        if (const auto base = parse_segment_file_name(name)) {
            bases.push_back(*base);
        }
    }
    if (bases.empty()) {
        plan.notes.emplace_back("no segment files; startup creates the first segment");
        return plan;
    }
    std::sort(bases.begin(), bases.end());

    std::vector<SegmentAnalysis> segments;
    segments.reserve(bases.size());
    for (std::size_t i = 0; i < bases.size(); ++i) {
        RIVET_ASSIGN_OR_RETURN(SegmentAnalysis seg,
                               analyze_segment(fs, dir, bases[i], i + 1 == bases.size(),
                                               plan.unrepairable, plan.notes));
        segments.push_back(std::move(seg));
    }
    if (!plan.unrepairable.empty()) {
        return plan;
    }
    RIVET_TRY(assemble(fs, dir, segments, names, plan));
    if (!plan.unrepairable.empty()) {
        plan.damage.clear();
        plan.gaps.clear();
        plan.steps.clear();
    }
    return plan;
}

}  // namespace rivet::storage
