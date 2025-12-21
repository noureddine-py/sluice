#pragma once

// The backup manifest (docs/operations/backup-and-restore.md, "Manifest").
//
// A text file, one record per line, fields separated by single spaces:
//
//   rivet-backup 1
//   created_ms <i64>
//   data_format <FORMAT marker without its newline>
//   incarnation <u64>
//   metadata_log <first offset> <end offset>
//   snapshot <applied offset> | snapshot none
//   topic <id> <partitions> <durability> <name>          (one per topic)
//   partition <topic id> <index> <log start> <log end>   (one per partition)
//   file <size> <sha256 hex> <relative path>             (one per file)
//   end <sha256 hex of every byte before this line>
//
// The trailing digest makes a truncated or edited manifest detectable, and
// the manifest is written last, atomically, so its presence means every file
// it lists was written and synced. Paths are checked against the layouts a
// backup can contain, so a manifest cannot direct restore outside its target.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "storage/partition_log.hpp"

namespace rivet::operations {

inline constexpr std::string_view kManifestName = "MANIFEST";
inline constexpr std::uint32_t kManifestVersion = 1;

struct ManifestTopic {
    std::uint64_t id = 0;
    std::string name;
    std::uint32_t partitions = 0;
    storage::Durability durability = storage::Durability::fsync;

    friend bool operator==(const ManifestTopic&, const ManifestTopic&) = default;
};

struct ManifestPartition {
    std::uint64_t topic_id = 0;
    std::uint32_t partition = 0;
    std::uint64_t log_start_offset = 0;
    std::uint64_t log_end_offset = 0;

    friend bool operator==(const ManifestPartition&, const ManifestPartition&) = default;
};

struct ManifestFile {
    std::uint64_t size = 0;
    std::string sha256;
    std::string path;  // relative, '/'-separated

    friend bool operator==(const ManifestFile&, const ManifestFile&) = default;
};

struct Manifest {
    std::int64_t created_ms = 0;
    std::string data_format;  // e.g. "rivet-data-directory 1"
    std::uint64_t incarnation = 0;
    std::uint64_t metadata_log_start = 0;
    std::uint64_t metadata_log_end = 0;
    std::optional<std::uint64_t> snapshot_applied_offset{};
    std::vector<ManifestTopic> topics;
    std::vector<ManifestPartition> partitions;
    std::vector<ManifestFile> files;

    friend bool operator==(const Manifest&, const Manifest&) = default;
};

// True for "FORMAT", "meta/snapshot", "meta/log/<base>.{log,idx}" and
// "topics/<id>/<index>/<base>.{log,idx}".
[[nodiscard]] bool is_backup_path(std::string_view path);

[[nodiscard]] Result<std::string> encode_manifest(const Manifest& manifest);
// corrupt_data naming the line for anything malformed, truncated or
// inconsistent; unsupported_format for another manifest version.
[[nodiscard]] Result<Manifest> decode_manifest(std::string_view text);

}  // namespace rivet::operations
