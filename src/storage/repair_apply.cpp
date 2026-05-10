#include "storage/repair_apply.hpp"

#include <algorithm>
#include <format>
#include <memory>

#include "base/crc32c.hpp"
#include "base/try.hpp"
#include "storage/segment.hpp"

namespace rivet::storage {
namespace {

namespace fs = std::filesystem;

constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;
constexpr std::size_t kCopyChunkBytes = 1U << 20U;
constexpr std::uint32_t kMaxPathBytes = 4096;
constexpr std::uint32_t kMaxSteps = 1U << 20U;
constexpr std::uint64_t kMaxIntentBytes = 64ULL << 20U;

bool known_action(std::uint8_t value) {
    return value >= static_cast<std::uint8_t>(RepairAction::quarantine)
           && value <= static_cast<std::uint8_t>(RepairAction::remove_index);
}

// Copies `range` of `source` to `dest` at `dest_offset`, checking that the
// bytes still have checksum `crc`.
Status copy_checked(const io::File& source, ByteRange range, io::File& dest,
                    std::uint64_t dest_offset, std::uint32_t crc) {
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, source.size());
    if (size < range.end) {
        return make_error(kCorrupt, "{} is {} bytes; the repair needs bytes [{}, {}) of it",
                          source.path().string(), size, range.begin, range.end);
    }
    std::uint32_t actual = 0;
    Bytes buffer;
    for (std::uint64_t at = range.begin; at < range.end;) {
        const auto n =
            static_cast<std::size_t>(std::min<std::uint64_t>(kCopyChunkBytes, range.end - at));
        buffer.resize(n);
        RIVET_TRY(io::read_exact(source, at, buffer, ErrorCode::io_error));
        actual = crc32c_extend(actual, buffer);
        RIVET_TRY(dest.write_at(dest_offset + (at - range.begin), buffer));
        at += n;
    }
    if (actual != crc) {
        return make_error(kCorrupt,
                          "bytes [{}, {}) of {} changed since the repair was planned "
                          "(checksum {:#010x}, planned {:#010x})",
                          range.begin, range.end, source.path().string(), actual, crc);
    }
    return {};
}

Result<std::uint32_t> crc_of(const io::File& file, ByteRange range) {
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

// What `path` holds: whether it exists, and whether it is exactly
// `expected_size` bytes with checksum `crc` over [skip, size).
struct Holding {
    bool exists = false;
    bool matches = false;
};

Result<Holding> holding(io::FileSystem& fs, const fs::path& path, std::uint64_t expected_size,
                        std::uint64_t skip, std::uint32_t crc) {
    Holding h;
    RIVET_ASSIGN_OR_RETURN(h.exists, fs.exists(path));
    if (!h.exists) {
        return h;
    }
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
    if (size == expected_size) {
        RIVET_ASSIGN_OR_RETURN(const std::uint32_t actual, crc_of(*file, ByteRange{skip, size}));
        h.matches = actual == crc;
    }
    return h;
}

// Whether `path` starts with exactly `header`.
Result<bool> header_is(io::FileSystem& fs, const fs::path& path, const Bytes& header) {
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(path, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
    if (size < kSegmentHeaderSize) {
        return false;
    }
    Bytes current(kSegmentHeaderSize);
    RIVET_TRY(io::read_exact(*file, 0, current, ErrorCode::io_error));
    return current == header;
}

RepairStepStatus status(RepairStepState state, std::string detail = {}) {
    return RepairStepStatus{.state = state, .detail = std::move(detail)};
}

// Creates `path` and any missing parents, syncing each parent whose entries
// changed so the directory survives a crash.
Status create_directories(io::FileSystem& fs, const fs::path& path) {
    std::vector<fs::path> missing;
    for (fs::path p = path; !p.empty() && p != p.root_path(); p = p.parent_path()) {
        RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(p));
        if (exists) {
            break;
        }
        missing.push_back(p);
    }
    for (auto it = missing.rbegin(); it != missing.rend(); ++it) {
        RIVET_TRY(fs.create_directory(*it));
        RIVET_TRY(fs.sync_directory(it->parent_path()));
    }
    return {};
}

}  // namespace

std::string_view to_string(RepairStepState state) noexcept {
    switch (state) {
        case RepairStepState::done:
            return "done";
        case RepairStepState::pending:
            return "pending";
        case RepairStepState::blocked:
            return "blocked";
    }
    return "unknown";
}

Result<RepairStepStatus> repair_step_status(io::FileSystem& fs, const fs::path& dir,
                                            const fs::path& quarantine, const RepairStep& step) {
    const fs::path target = dir / segment_file_name(step.target);
    const std::string name = target.filename().string();
    switch (step.action) {
        case RepairAction::quarantine: {
            const fs::path dest = quarantine_file(quarantine, step);
            RIVET_ASSIGN_OR_RETURN(const Holding h,
                                   holding(fs, dest, step.bytes.size(), 0, step.crc));
            if (h.matches) {
                return status(RepairStepState::done);
            }
            return status(RepairStepState::pending,
                          h.exists ? std::format("{} exists but does not hold the planned bytes",
                                                 dest.string())
                                   : std::format("{} does not exist yet", dest.string()));
        }
        case RepairAction::create_segment: {
            // A complete target has exactly this header followed by the
            // planned bytes.
            RIVET_ASSIGN_OR_RETURN(const Holding h,
                                   holding(fs, target, kSegmentHeaderSize + step.bytes.size(),
                                           kSegmentHeaderSize, step.crc));
            if (h.matches) {
                RIVET_ASSIGN_OR_RETURN(const bool same,
                                       header_is(fs, target, encode_segment_header(step.header)));
                if (same) {
                    return status(RepairStepState::done);
                }
            }
            if (h.exists && step.source != step.target) {
                // Planning checked that no segment had this name, and a
                // created file appears only by rename, complete.
                return status(
                    RepairStepState::blocked,
                    std::format("{} exists but is not the segment this step creates", name));
            }
            return status(RepairStepState::pending);
        }
        case RepairAction::rewrite_header: {
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(target));
            if (!exists) {
                return status(RepairStepState::blocked, std::format("{} does not exist", name));
            }
            RIVET_ASSIGN_OR_RETURN(const bool same,
                                   header_is(fs, target, encode_segment_header(step.header)));
            return status(same ? RepairStepState::done : RepairStepState::pending);
        }
        case RepairAction::truncate: {
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(target));
            if (!exists) {
                return status(RepairStepState::blocked, std::format("{} does not exist", name));
            }
            RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(target, io::OpenMode::read_only));
            RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
            if (size == step.bytes.end) {
                return status(RepairStepState::done);
            }
            if (size < step.bytes.end) {
                return status(RepairStepState::blocked,
                              std::format("{} is {} bytes, shorter than the {} the step keeps",
                                          name, size, step.bytes.end));
            }
            return status(RepairStepState::pending, std::format("{} is {} bytes", name, size));
        }
        case RepairAction::remove_segment: {
            RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(target));
            return status(exists ? RepairStepState::pending : RepairStepState::done);
        }
        case RepairAction::remove_index: {
            RIVET_ASSIGN_OR_RETURN(const bool index, fs.exists(dir / index_file_name(step.target)));
            RIVET_ASSIGN_OR_RETURN(const bool checkpoint,
                                   fs.exists(dir / checkpoint_file_name(step.target)));
            return status(index || checkpoint ? RepairStepState::pending : RepairStepState::done);
        }
    }
    return make_error(ErrorCode::internal, "unknown repair action");
}

namespace {

class Applier {
  public:
    Applier(io::FileSystem& fs, fs::path dir, fs::path quarantine)
        : fs_(fs), dir_(std::move(dir)), quarantine_(std::move(quarantine)) {}

    Status run(const RepairStep& step) {
        RIVET_ASSIGN_OR_RETURN(const RepairStepStatus s,
                               repair_step_status(fs_, dir_, quarantine_, step));
        switch (s.state) {
            case RepairStepState::done:
                ++outcome_.steps_already_done;
                return {};
            case RepairStepState::blocked:
                return make_error(kCorrupt, "cannot {}: {}", describe(step), s.detail);
            case RepairStepState::pending:
                break;
        }
        RIVET_TRY(perform(step));
        ++outcome_.steps_run;
        return {};
    }

    [[nodiscard]] const RepairOutcome& outcome() const noexcept { return outcome_; }

  private:
    [[nodiscard]] fs::path segment(std::uint64_t base) const {
        return dir_ / segment_file_name(base);
    }

    // Carries out a step that repair_step_status judged pending.
    Status perform(const RepairStep& step) {
        switch (step.action) {
            case RepairAction::quarantine:
                return quarantine(step);
            case RepairAction::create_segment:
                return create_segment(step);
            case RepairAction::rewrite_header:
                return rewrite_header(step);
            case RepairAction::truncate:
                return truncate(step);
            case RepairAction::remove_segment:
                return remove_if_present(segment(step.target));
            case RepairAction::remove_index:
                RIVET_TRY(remove_if_present(dir_ / index_file_name(step.target)));
                return remove_if_present(dir_ / checkpoint_file_name(step.target));
        }
        return make_error(ErrorCode::internal, "unknown repair action");
    }

    Status quarantine(const RepairStep& step) {
        const fs::path dest = quarantine_file(quarantine_, step);
        fs::path tmp = dest;
        tmp += ".tmp";
        {
            RIVET_ASSIGN_OR_RETURN(const auto source,
                                   fs_.open(segment(step.source), io::OpenMode::read_only));
            RIVET_ASSIGN_OR_RETURN(auto out, fs_.open(tmp, io::OpenMode::create_or_open));
            RIVET_TRY(out->truncate(0));
            RIVET_TRY(copy_checked(*source, step.bytes, *out, 0, step.crc));
            RIVET_TRY(out->sync());
        }
        RIVET_TRY(fs_.rename(tmp, dest));
        // Durable before any later step can destroy the source bytes.
        RIVET_TRY(fs_.sync_directory(quarantine_));
        outcome_.bytes_quarantined += step.bytes.size();
        return {};
    }

    Status create_segment(const RepairStep& step) {
        const fs::path dest = segment(step.target);
        const Bytes header = encode_segment_header(step.header);
        fs::path tmp = dest;
        tmp += ".tmp";
        {
            RIVET_ASSIGN_OR_RETURN(auto out, fs_.open(tmp, io::OpenMode::create_or_open));
            RIVET_TRY(out->truncate(0));
            RIVET_TRY(out->write_at(0, header));
            if (step.bytes.size() > 0) {
                RIVET_ASSIGN_OR_RETURN(const auto source,
                                       fs_.open(segment(step.source), io::OpenMode::read_only));
                RIVET_TRY(copy_checked(*source, step.bytes, *out, kSegmentHeaderSize, step.crc));
            }
            RIVET_TRY(out->sync());
        }
        RIVET_TRY(fs_.rename(tmp, dest));
        RIVET_TRY(fs_.sync_directory(dir_));
        outcome_.bytes_copied += step.bytes.size();
        return {};
    }

    Status rewrite_header(const RepairStep& step) {
        RIVET_ASSIGN_OR_RETURN(auto file, fs_.open(segment(step.target), io::OpenMode::read_write));
        RIVET_TRY(file->write_at(0, encode_segment_header(step.header)));
        return file->sync();
    }

    Status truncate(const RepairStep& step) {
        RIVET_ASSIGN_OR_RETURN(auto file, fs_.open(segment(step.target), io::OpenMode::read_write));
        RIVET_TRY(file->truncate(step.bytes.end));
        return file->sync();
    }

    Status remove_if_present(const fs::path& path) {
        RIVET_ASSIGN_OR_RETURN(const bool exists, fs_.exists(path));
        if (!exists) {
            return {};
        }
        return fs_.remove_file(path);
    }

    io::FileSystem& fs_;
    fs::path dir_;
    fs::path quarantine_;
    RepairOutcome outcome_;
};

// Checks, before anything is written, that every range the plan reads still
// holds what it held when the plan was made.
Status check_sources(io::FileSystem& fs, const fs::path& dir, const PartitionRepairPlan& plan) {
    for (const RepairStep& step : plan.steps) {
        const bool reads =
            step.action == RepairAction::quarantine
            || (step.action == RepairAction::create_segment && step.bytes.size() > 0);
        if (!reads) {
            continue;
        }
        RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(dir / segment_file_name(step.source),
                                                        io::OpenMode::read_only));
        RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, file->size());
        if (size < step.bytes.end) {
            return make_error(kCorrupt,
                              "{} changed since the repair was planned: it is {} bytes, the plan "
                              "reads up to {}",
                              file->path().string(), size, step.bytes.end);
        }
        RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, crc_of(*file, step.bytes));
        if (crc != step.crc) {
            return make_error(kCorrupt, "bytes [{}, {}) of {} changed since the repair was planned",
                              step.bytes.begin, step.bytes.end, file->path().string());
        }
    }
    return {};
}

// Opens every sealed segment the repair wrote with the server's own code,
// which validates it batch by batch against its header and writes the
// derived index it lacks, so the repaired partition verifies clean and
// starts without a rebuild. Failure here means the result would not load;
// the intent stays and the partition stays offline.
Status check_and_index(io::FileSystem& fs, const fs::path& dir, const PartitionRepairPlan& plan) {
    RIVET_ASSIGN_OR_RETURN(const std::vector<std::string> names, fs.list_directory(dir));
    std::uint64_t last = 0;
    for (const std::string& name : names) {
        if (const auto base = parse_segment_file_name(name)) {
            last = std::max(last, *base);
        }
    }
    std::vector<std::uint64_t> touched;
    for (const RepairStep& step : plan.steps) {
        const bool writes = step.action == RepairAction::create_segment
                            || step.action == RepairAction::truncate
                            || step.action == RepairAction::rewrite_header;
        if (writes && step.target != last) {
            touched.push_back(step.target);
        }
    }
    std::sort(touched.begin(), touched.end());
    touched.erase(std::unique(touched.begin(), touched.end()), touched.end());
    const SegmentOptions options{.index_interval_bytes = kDefaultIndexIntervalBytes};
    for (const std::uint64_t base : touched) {
        SegmentRecovery recovery;
        Result<std::shared_ptr<Segment>> segment =
            Segment::open_sealed(fs, dir, base, options, recovery);
        if (!segment.ok()) {
            return with_context(std::move(segment).error(),
                                "the repaired segment does not validate");
        }
    }
    return {};
}

}  // namespace

Bytes encode_repair_intent(const RepairIntent& intent) {
    Bytes out;
    ByteWriter w(out);
    w.u32(kRepairIntentMagic);
    w.u16(kRepairIntentVersion);
    w.u16(0);
    const std::string path = intent.quarantine.string();
    w.u32(static_cast<std::uint32_t>(path.size()));
    w.bytes(as_bytes(path));
    w.u32(static_cast<std::uint32_t>(intent.steps.size()));
    for (const RepairStep& s : intent.steps) {
        w.u8(static_cast<std::uint8_t>(s.action));
        w.u8(0);
        w.u16(s.header.flags);
        w.u64(s.source);
        w.u64(s.target);
        w.u64(s.bytes.begin);
        w.u64(s.bytes.end);
        w.u64(s.header.base_offset);
        w.i64(s.header.created_ms);
        w.u32(s.crc);
    }
    w.u32(crc32c(out));
    return out;
}

Result<RepairIntent> decode_repair_intent(ByteSpan data) {
    if (data.size() < 4) {
        return make_error(kCorrupt, "repair intent is {} bytes", data.size());
    }
    const ByteSpan body = data.first(data.size() - 4);
    ByteReader tail(data.subspan(data.size() - 4), kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t crc, tail.u32());
    if (crc32c(body) != crc) {
        return make_error(kCorrupt, "repair intent checksum mismatch");
    }
    ByteReader r(body, kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t magic, r.u32());
    if (magic != kRepairIntentMagic) {
        return make_error(kCorrupt, "bad repair intent magic {:#010x}", magic);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, r.u16());
    if (version != kRepairIntentVersion) {
        return make_error(ErrorCode::unsupported_format, "unsupported repair intent version {}",
                          version);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t flags, r.u16());
    if (flags != 0) {
        return make_error(kCorrupt, "repair intent flags {:#06x} not zero", flags);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t path_size, r.u32());
    if (path_size == 0 || path_size > kMaxPathBytes) {
        return make_error(kCorrupt, "repair intent quarantine path length {} is invalid",
                          path_size);
    }
    RIVET_ASSIGN_OR_RETURN(const ByteSpan path, r.bytes(path_size));
    RepairIntent intent;
    intent.quarantine = fs::path(std::string(as_string_view(path)));
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t count, r.u32());
    if (count == 0 || count > kMaxSteps) {
        return make_error(kCorrupt, "repair intent step count {} is invalid", count);
    }
    intent.steps.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        RepairStep s;
        RIVET_ASSIGN_OR_RETURN(const std::uint8_t action, r.u8());
        if (!known_action(action)) {
            return make_error(kCorrupt, "repair intent step {} has unknown action {}", i, action);
        }
        s.action = static_cast<RepairAction>(action);
        RIVET_ASSIGN_OR_RETURN(const std::uint8_t reserved, r.u8());
        if (reserved != 0) {
            return make_error(kCorrupt, "repair intent step {} reserved byte not zero", i);
        }
        RIVET_ASSIGN_OR_RETURN(s.header.flags, r.u16());
        if ((s.header.flags & ~kKnownSegmentFlags) != 0) {
            return make_error(kCorrupt, "repair intent step {} has unknown segment flags", i);
        }
        RIVET_ASSIGN_OR_RETURN(s.source, r.u64());
        RIVET_ASSIGN_OR_RETURN(s.target, r.u64());
        RIVET_ASSIGN_OR_RETURN(s.bytes.begin, r.u64());
        RIVET_ASSIGN_OR_RETURN(s.bytes.end, r.u64());
        if (s.bytes.begin > s.bytes.end) {
            return make_error(kCorrupt, "repair intent step {} has a reversed byte range", i);
        }
        RIVET_ASSIGN_OR_RETURN(s.header.base_offset, r.u64());
        RIVET_ASSIGN_OR_RETURN(s.header.created_ms, r.i64());
        RIVET_ASSIGN_OR_RETURN(s.crc, r.u32());
        intent.steps.push_back(s);
    }
    if (r.remaining() != 0) {
        return make_error(kCorrupt, "repair intent has {} trailing bytes", r.remaining());
    }
    return intent;
}

Result<std::optional<RepairIntent>> read_repair_intent(io::FileSystem& fs, const fs::path& dir) {
    const fs::path path = dir / kRepairIntentName;
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(path));
    if (!exists) {
        return std::optional<RepairIntent>();
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes data, io::read_file(fs, path, kMaxIntentBytes));
    Result<RepairIntent> intent = decode_repair_intent(data);
    if (!intent.ok()) {
        return with_context(std::move(intent).error(), path.string());
    }
    return std::optional<RepairIntent>(std::move(intent).value());
}

fs::path quarantine_file(const fs::path& quarantine, const RepairStep& step) {
    return quarantine
           / std::format("{}.{}-{}", segment_file_name(step.source), step.bytes.begin,
                         step.bytes.end);
}

Result<RepairOutcome> apply_partition_repair(io::FileSystem& fs, const fs::path& dir,
                                             const PartitionRepairPlan& plan,
                                             const fs::path& quarantine) {
    if (!plan.unrepairable.empty()) {
        return make_error(ErrorCode::invalid_argument, "{}: the partition cannot be repaired: {}",
                          dir.string(), plan.unrepairable.front());
    }
    if (!plan.needed()) {
        return RepairOutcome{};
    }
    fs::path target = quarantine;
    if (plan.interrupted) {
        if (!quarantine.empty() && quarantine != plan.quarantine) {
            return make_error(ErrorCode::invalid_argument,
                              "{}: the interrupted repair writes to {}; pass that directory",
                              dir.string(), plan.quarantine.string());
        }
        target = plan.quarantine;
    }
    if (target.empty() || !target.is_absolute()) {
        return make_error(ErrorCode::invalid_argument,
                          "the quarantine directory must be an absolute path");
    }

    if (!plan.interrupted) {
        RIVET_TRY(check_sources(fs, dir, plan));
        RIVET_TRY(create_directories(fs, target));
        RIVET_TRY(io::write_file_atomically(
            fs, dir / kRepairIntentName,
            encode_repair_intent(RepairIntent{.quarantine = target, .steps = plan.steps})));
    } else {
        RIVET_TRY(create_directories(fs, target));
    }

    Applier applier(fs, dir, target);
    for (const RepairStep& step : plan.steps) {
        if (Status s = applier.run(step); !s.ok()) {
            return with_context(std::move(s).error(),
                                std::format("repair step \"{}\"", describe(step)));
        }
    }
    // Removals and renames are durable before the intent goes; until then a
    // restart refuses the partition and a rerun finishes the steps.
    RIVET_TRY(fs.sync_directory(dir));
    RIVET_TRY(check_and_index(fs, dir, plan));
    RIVET_TRY(fs.remove_file(dir / kRepairIntentName));
    RIVET_TRY(fs.sync_directory(dir));
    return applier.outcome();
}

}  // namespace rivet::storage
