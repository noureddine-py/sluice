#include "operations/backup.hpp"

#include <algorithm>
#include <format>
#include <random>
#include <set>

#include "base/try.hpp"
#include "catalog/data_directory.hpp"
#include "catalog/metadata_codec.hpp"
#include "operations/catalog_reader.hpp"
#include "operations/sha256.hpp"
#include "storage/segment.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;

constexpr std::size_t kCopyChunk = 1U << 20U;
constexpr std::uint64_t kMaxManifestBytes = 64ULL << 20U;

struct Hashed {
    std::uint64_t size = 0;
    std::string sha256;
};

// Copies the first `length` bytes of `from` into the new file `to`, hashing
// them on the way, and syncs `to`.
Result<std::string> copy_prefix(io::FileSystem& fs, const fs::path& from, const fs::path& to,
                                std::uint64_t length) {
    RIVET_ASSIGN_OR_RETURN(const auto in, fs.open(from, io::OpenMode::read_only));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t size, in->size());
    if (size < length) {
        return make_error(ErrorCode::io_error, "{} is {} bytes, expected at least {}",
                          from.string(), size, length);
    }
    RIVET_ASSIGN_OR_RETURN(const auto out, fs.open(to, io::OpenMode::create_exclusive));
    RIVET_ASSIGN_OR_RETURN(Sha256 hasher, Sha256::create());
    Bytes buf;
    for (std::uint64_t done = 0; done < length;) {
        buf.resize(static_cast<std::size_t>(std::min<std::uint64_t>(kCopyChunk, length - done)));
        RIVET_TRY(io::read_exact(*in, done, buf, ErrorCode::io_error));
        RIVET_TRY(hasher.update(buf));
        RIVET_TRY(out->write_at(done, buf));
        done += buf.size();
    }
    RIVET_TRY(out->sync());
    return hasher.finish();
}

Result<Hashed> hash_file(io::FileSystem& fs, const fs::path& path) {
    RIVET_ASSIGN_OR_RETURN(const auto in, fs.open(path, io::OpenMode::read_only));
    Hashed out;
    RIVET_ASSIGN_OR_RETURN(out.size, in->size());
    RIVET_ASSIGN_OR_RETURN(Sha256 hasher, Sha256::create());
    Bytes buf;
    for (std::uint64_t done = 0; done < out.size;) {
        buf.resize(static_cast<std::size_t>(std::min<std::uint64_t>(kCopyChunk, out.size - done)));
        RIVET_TRY(io::read_exact(*in, done, buf, ErrorCode::io_error));
        RIVET_TRY(hasher.update(buf));
        done += buf.size();
    }
    RIVET_ASSIGN_OR_RETURN(out.sha256, hasher.finish());
    return out;
}

// The directories a data directory (or backup) needs for `manifest`, parents first.
std::vector<fs::path> layout(const Manifest& manifest) {
    std::vector<fs::path> dirs{"meta", "meta/log", "topics"};
    for (const ManifestTopic& t : manifest.topics) {
        dirs.push_back(fs::path("topics") / std::to_string(t.id));
    }
    for (const ManifestPartition& p : manifest.partitions) {
        dirs.push_back(fs::path("topics") / std::to_string(p.topic_id)
                       / std::to_string(p.partition));
    }
    return dirs;
}

Status create_layout(io::FileSystem& fs, const fs::path& root, const std::vector<fs::path>& dirs) {
    for (const fs::path& d : dirs) {
        RIVET_TRY(fs.create_directory(root / d));
    }
    return {};
}

// Makes every created directory entry durable, children before parents.
Status sync_layout(io::FileSystem& fs, const fs::path& root, const std::vector<fs::path>& dirs) {
    for (auto it = dirs.rbegin(); it != dirs.rend(); ++it) {
        RIVET_TRY(fs.sync_directory(root / *it));
    }
    RIVET_TRY(fs.sync_directory(root));
    return fs.sync_directory(root.has_parent_path() ? root.parent_path() : fs::path("."));
}

// True if `inner` is `outer` or lies below it.
bool is_within(const fs::path& inner, const fs::path& outer) {
    const fs::path a = fs::weakly_canonical(fs::absolute(inner));
    const fs::path b = fs::weakly_canonical(fs::absolute(outer));
    auto ai = a.begin();
    for (auto bi = b.begin(); bi != b.end(); ++bi, ++ai) {
        if (bi->empty()) {
            continue;
        }
        if (ai == a.end() || *ai != *bi) {
            return false;
        }
    }
    return true;
}

// Writes `contents` as the new file `root / rel`, synced, and records it.
Status write_new(io::FileSystem& fs, const fs::path& root, const fs::path& rel, ByteSpan contents,
                 BackupOutcome& out) {
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(root / rel, io::OpenMode::create_exclusive));
    RIVET_TRY(file->write_at(0, contents));
    RIVET_TRY(file->sync());
    RIVET_ASSIGN_OR_RETURN(Sha256 hasher, Sha256::create());
    RIVET_TRY(hasher.update(contents));
    RIVET_ASSIGN_OR_RETURN(std::string digest, hasher.finish());
    out.manifest.files.push_back({contents.size(), std::move(digest), rel.generic_string()});
    out.bytes += contents.size();
    return {};
}

// Copies the pinned prefix of a live segment into the new file `root / rel`.
Status copy_pinned(io::FileSystem& fs, const fs::path& root, const fs::path& rel,
                   const storage::PinnedSegment& pinned, BackupOutcome& out) {
    RIVET_ASSIGN_OR_RETURN(const auto file, fs.open(root / rel, io::OpenMode::create_exclusive));
    RIVET_ASSIGN_OR_RETURN(Sha256 hasher, Sha256::create());
    Bytes buf;
    for (std::uint64_t done = 0; done < pinned.length;) {
        buf.resize(
            static_cast<std::size_t>(std::min<std::uint64_t>(kCopyChunk, pinned.length - done)));
        RIVET_TRY(pinned.segment->read_raw(done, buf));
        RIVET_TRY(hasher.update(buf));
        RIVET_TRY(file->write_at(done, buf));
        done += buf.size();
    }
    RIVET_TRY(file->sync());
    RIVET_ASSIGN_OR_RETURN(std::string digest, hasher.finish());
    out.manifest.files.push_back({pinned.length, std::move(digest), rel.generic_string()});
    out.bytes += pinned.length;
    return {};
}

std::string format_name() {
    std::string_view marker = catalog::kFormatMarker;
    marker.remove_suffix(1);  // the newline
    return std::string(marker);
}

}  // namespace

bool BackupCheck::ok() const noexcept {
    return manifest.has_value()
           && std::none_of(findings.begin(), findings.end(),
                           [](const Finding& f) { return f.severity == Severity::error; });
}

Result<BackupOutcome> backup_data_directory(io::FileSystem& fs, const fs::path& source,
                                            const fs::path& dest, const Clock& clock) {
    // The shared lock keeps rivetd out for the whole copy.
    RIVET_ASSIGN_OR_RETURN(const auto lock, open_data_directory(fs, source, true));
    BackupOutcome out;
    std::vector<Finding> findings;
    RIVET_ASSIGN_OR_RETURN(const CatalogView catalog, read_catalog(fs, source, findings));

    struct PartitionSource {
        std::uint64_t topic_id;
        std::uint32_t partition;
        PartitionScan scan;
    };
    std::vector<PartitionSource> partitions;
    Manifest& m = out.manifest;
    if (catalog.usable) {
        for (const auto& [id, topic] : catalog.state.topics) {
            if (topic.state != catalog::TopicState::active) {
                continue;  // the restored server finishes the deletion
            }
            m.topics.push_back({id, topic.name, topic.partitions, topic.config.durability});
            for (std::uint32_t p = 0; p < topic.partitions; ++p) {
                const fs::path rel = fs::path("topics") / std::to_string(id) / std::to_string(p);
                RIVET_ASSIGN_OR_RETURN(PartitionScan scan,
                                       scan_partition(fs, source, rel, {}, findings, nullptr));
                m.partitions.push_back({id, p, scan.log_start_offset, scan.log_end_offset});
                partitions.push_back({id, p, std::move(scan)});
            }
        }
    }
    std::copy_if(findings.begin(), findings.end(), std::back_inserter(out.findings),
                 [](const Finding& f) { return f.severity == Severity::error; });
    if (!out.findings.empty()) {
        return out;  // a consistent backup of a directory startup would refuse is impossible
    }

    RIVET_ASSIGN_OR_RETURN(const bool dest_exists, fs.exists(dest));
    if (dest_exists) {
        return make_error(ErrorCode::already_exists,
                          "{} already exists; a backup needs a new directory", dest.string());
    }
    RIVET_TRY(fs.create_directory(dest));
    const std::vector<fs::path> dirs = layout(m);
    RIVET_TRY(create_layout(fs, dest, dirs));

    const auto copy = [&](const fs::path& rel, std::uint64_t length) -> Status {
        RIVET_ASSIGN_OR_RETURN(std::string digest,
                               copy_prefix(fs, source / rel, dest / rel, length));
        m.files.push_back({length, std::move(digest), rel.generic_string()});
        out.bytes += length;
        return {};
    };
    RIVET_ASSIGN_OR_RETURN(const Hashed format, hash_file(fs, source / "FORMAT"));
    RIVET_TRY(copy("FORMAT", format.size));
    if (catalog.snapshot_present) {
        RIVET_ASSIGN_OR_RETURN(const Hashed snap, hash_file(fs, source / "meta" / "snapshot"));
        RIVET_TRY(copy("meta/snapshot", snap.size));
    }
    // Segments up to the end startup keeps. An index is copied only when it
    // validates against its segment; otherwise startup rebuilds it.
    const auto copy_log = [&](const fs::path& rel, const PartitionScan& scan) -> Status {
        for (const SegmentScan& seg : scan.segments) {
            RIVET_TRY(copy(rel / seg.name, seg.valid_end));
            if (seg.index == IndexState::valid) {
                const fs::path idx = rel / storage::index_file_name(seg.base_offset);
                RIVET_ASSIGN_OR_RETURN(const Hashed index, hash_file(fs, source / idx));
                RIVET_TRY(copy(idx, index.size));
            }
        }
        return {};
    };
    RIVET_TRY(copy_log("meta/log", catalog.metadata_log));
    for (const PartitionSource& p : partitions) {
        RIVET_TRY(copy_log(
            fs::path("topics") / std::to_string(p.topic_id) / std::to_string(p.partition), p.scan));
    }
    RIVET_TRY(sync_layout(fs, dest, dirs));

    m.created_ms = clock.wall_time_ms();
    m.data_format = format_name();
    m.incarnation = catalog.state.incarnation;
    m.metadata_log_start = catalog.metadata_log.log_start_offset;
    m.metadata_log_end = catalog.metadata_log.log_end_offset;
    if (catalog.snapshot_present) {
        m.snapshot_applied_offset = catalog.snapshot_applied_offset;
    }
    RIVET_ASSIGN_OR_RETURN(const std::string manifest, encode_manifest(m));
    // Last, and atomically: its presence certifies everything above.
    RIVET_TRY(io::write_file_atomically(fs, dest / kManifestName, as_bytes(manifest)));
    out.completed = true;
    return out;
}

Result<BackupOutcome> backup_live(io::FileSystem& fs, broker::Broker& broker, const fs::path& dest,
                                  const Clock& clock) {
    if (is_within(dest, broker.data_directory())) {
        return make_error(ErrorCode::invalid_argument,
                          "{} is inside the data directory; a backup must be written elsewhere",
                          dest.string());
    }
    RIVET_ASSIGN_OR_RETURN(const bool dest_exists, fs.exists(dest));
    if (dest_exists) {
        return make_error(ErrorCode::already_exists,
                          "{} already exists; a backup needs a new directory", dest.string());
    }
    RIVET_ASSIGN_OR_RETURN(const broker::BackupCapture capture, broker.capture_backup());
    const catalog::CatalogState& state = capture.catalog.state;
    const std::uint64_t applied = capture.catalog.applied_offset;

    BackupOutcome out;
    Manifest& m = out.manifest;
    for (const auto& [id, topic] : state.topics) {
        if (topic.state == catalog::TopicState::active) {
            m.topics.push_back({id, topic.name, topic.partitions, topic.config.durability});
        }
    }
    for (const broker::BackupCapture::Partition& p : capture.partitions) {
        m.partitions.push_back(
            {p.topic_id, p.partition, p.log.log_start_offset, p.log.high_watermark});
    }

    RIVET_TRY(fs.create_directory(dest));
    const std::vector<fs::path> dirs = layout(m);
    RIVET_TRY(create_layout(fs, dest, dirs));
    RIVET_TRY(write_new(fs, dest, "FORMAT", as_bytes(catalog::kFormatMarker), out));
    // The catalog as one snapshot, and a metadata log that starts where the
    // snapshot ends: the restored server replays nothing and journals its
    // new incarnation at `applied`.
    RIVET_TRY(write_new(fs, dest, "meta/snapshot", catalog::encode_snapshot(capture.catalog), out));
    RIVET_TRY(write_new(fs, dest, fs::path("meta/log") / storage::segment_file_name(applied),
                        storage::encode_segment_header(storage::SegmentHeader{
                            .base_offset = applied, .created_ms = clock.wall_time_ms()}),
                        out));
    for (const broker::BackupCapture::Partition& p : capture.partitions) {
        const fs::path rel =
            fs::path("topics") / std::to_string(p.topic_id) / std::to_string(p.partition);
        for (const storage::PinnedSegment& seg : p.log.segments) {
            const std::uint64_t base = seg.segment->base_offset();
            RIVET_TRY(copy_pinned(fs, dest, rel / storage::segment_file_name(base), seg, out));
            if (seg.sealed) {
                RIVET_TRY(write_new(fs, dest, rel / storage::index_file_name(base),
                                    seg.segment->encode_index(), out));
            }
        }
    }
    RIVET_TRY(sync_layout(fs, dest, dirs));

    m.created_ms = clock.wall_time_ms();
    m.data_format = format_name();
    m.incarnation = state.incarnation;
    m.metadata_log_start = applied;
    m.metadata_log_end = applied;
    m.snapshot_applied_offset = applied;
    RIVET_ASSIGN_OR_RETURN(const std::string manifest, encode_manifest(m));
    RIVET_TRY(io::write_file_atomically(fs, dest / kManifestName, as_bytes(manifest)));
    out.completed = true;
    return out;
}

Result<BackupCheck> verify_backup(io::FileSystem& fs, const fs::path& backup) {
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs.exists(backup));
    if (!exists) {
        return make_error(ErrorCode::not_found, "{} does not exist", backup.string());
    }
    BackupCheck check;
    const fs::path manifest_path = backup / kManifestName;
    RIVET_ASSIGN_OR_RETURN(const bool has_manifest, fs.exists(manifest_path));
    if (!has_manifest) {
        check.findings.push_back({Severity::error, std::string(kManifestName),
                                  "missing: the backup is incomplete (interrupted?) or this is "
                                  "not a backup"});
        return check;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes raw, io::read_file(fs, manifest_path, kMaxManifestBytes));
    Result<Manifest> manifest = decode_manifest(as_string_view(raw));
    if (!manifest.ok()) {
        check.findings.push_back(
            {Severity::error, std::string(kManifestName), manifest.error().message()});
        return check;
    }
    const Manifest& m = check.manifest.emplace(std::move(manifest).value());
    if (m.data_format != format_name()) {
        check.findings.push_back({Severity::error, "FORMAT",
                                  std::format("backup is of data format '{}'; this build restores "
                                              "'{}'",
                                              m.data_format, format_name())});
    }
    std::set<std::string, std::less<>> listed;
    for (const ManifestFile& f : m.files) {
        listed.insert(f.path);
        const auto present = fs.exists(backup / f.path);
        if (!present.ok() || !*present) {
            check.findings.push_back(
                {Severity::error, f.path, "listed in the manifest but missing"});
            continue;
        }
        auto hashed = hash_file(fs, backup / f.path);
        if (!hashed.ok()) {
            check.findings.push_back(
                {Severity::error, f.path, "cannot be read: " + hashed.error().to_string()});
            continue;
        }
        ++check.files_checked;
        check.bytes_checked += hashed->size;
        if (hashed->size != f.size) {
            check.findings.push_back(
                {Severity::error, f.path,
                 std::format("is {} bytes, the manifest says {}", hashed->size, f.size)});
        } else if (hashed->sha256 != f.sha256) {
            check.findings.push_back({Severity::error, f.path,
                                      "SHA-256 does not match the manifest: the file is damaged"});
        }
    }
    // Files restore would ignore, in the directories a backup consists of.
    std::vector<fs::path> dirs{"meta/log"};
    for (const ManifestPartition& p : m.partitions) {
        dirs.push_back(fs::path("topics") / std::to_string(p.topic_id)
                       / std::to_string(p.partition));
    }
    for (const fs::path& d : dirs) {
        const auto names = fs.list_directory(backup / d);
        for (const std::string& name : names.ok() ? *names : std::vector<std::string>{}) {
            if (!listed.contains((d / name).generic_string())) {
                check.findings.push_back({Severity::warning, (d / name).generic_string(),
                                          "not listed in the manifest; restore ignores it"});
            }
        }
    }
    return check;
}

Result<RestoreOutcome> restore_backup(io::FileSystem& fs, const fs::path& backup,
                                      const fs::path& target) {
    RIVET_ASSIGN_OR_RETURN(const bool target_exists, fs.exists(target));
    if (target_exists) {
        return make_error(ErrorCode::already_exists,
                          "{} already exists; restore only creates a new data directory",
                          target.string());
    }
    const fs::path parent = target.has_parent_path() ? target.parent_path() : fs::path(".");
    RIVET_ASSIGN_OR_RETURN(const bool parent_exists, fs.exists(parent));
    if (!parent_exists) {
        return make_error(ErrorCode::not_found, "{} does not exist", parent.string());
    }
    RestoreOutcome out;
    RIVET_ASSIGN_OR_RETURN(out.check, verify_backup(fs, backup));
    if (!out.check.ok() || !out.check.manifest) {
        return out;
    }
    const Manifest& m = *out.check.manifest;

    fs::path staging;
    std::random_device random;
    do {
        staging = parent / std::format("{}.restoring-{:08x}", target.filename().string(), random());
    } while (fs.exists(staging).value_or(true));
    RIVET_TRY(fs.create_directory(staging));

    const std::vector<fs::path> dirs = layout(m);
    const auto stage = [&]() -> Status {
        RIVET_TRY(create_layout(fs, staging, dirs));
        RIVET_TRY(fs.create_directory(staging / "trash"));
        for (const ManifestFile& f : m.files) {
            if (f.path == "FORMAT") {
                continue;  // written last, after the rename
            }
            RIVET_ASSIGN_OR_RETURN(const std::string digest,
                                   copy_prefix(fs, backup / f.path, staging / f.path, f.size));
            if (digest != f.sha256) {
                return make_error(ErrorCode::corrupt_data, "{} changed since it was verified",
                                  f.path);
            }
        }
        RIVET_TRY(fs.sync_directory(staging / "trash"));
        return sync_layout(fs, staging, dirs);
    };
    if (Status staged = stage(); !staged.ok()) {
        (void)fs.remove_tree(staging);
        return with_context(std::move(staged).error(), "restore failed; nothing was restored");
    }
    if (Status renamed = fs.rename(staging, target); !renamed.ok()) {
        (void)fs.remove_tree(staging);
        return with_context(std::move(renamed).error(), "restore failed; nothing was restored");
    }
    RIVET_TRY(fs.sync_directory(parent));

    // FORMAT makes the directory a data directory: written only now, so an
    // interrupted restore never leaves anything rivetd would open.
    RIVET_ASSIGN_OR_RETURN(const Bytes format, io::read_file(fs, backup / "FORMAT", 256));
    const auto listed = std::find_if(m.files.begin(), m.files.end(),
                                     [](const ManifestFile& f) { return f.path == "FORMAT"; });
    RIVET_ASSIGN_OR_RETURN(const std::string digest, sha256_hex(format));
    if (listed == m.files.end() || listed->sha256 != digest) {
        return make_error(ErrorCode::corrupt_data,
                          "FORMAT is missing from the backup or changed since it was verified; "
                          "{} is incomplete and must be removed",
                          target.string());
    }
    if (Status written = io::write_file_atomically(fs, target / "FORMAT", format); !written.ok()) {
        return with_context(
            std::move(written).error(),
            std::format("{} is incomplete (no FORMAT) and must be removed", target.string()));
    }
    out.completed = true;
    return out;
}

}  // namespace rivet::operations
