#pragma once

// A data directory written by the real Broker, and the logical state a
// Broker reports for a data directory, for the operations tests.

#include <cstdint>
#include <filesystem>
#include <map>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "base/bytes.hpp"
#include "catalog/topic.hpp"

namespace rivet::test {

// What clients can observe of a data directory: topics with their configs,
// every partition's offsets and stored batches (byte for byte), and the
// committed positions of the groups the fixture uses.
struct LogicalState {
    struct Partition {
        std::uint64_t log_start_offset = 0;
        std::uint64_t high_watermark = 0;
        Bytes batches;

        friend bool operator==(const Partition&, const Partition&) = default;
    };
    std::map<std::string, catalog::TopicInfo> topics;
    std::map<std::pair<std::string, std::uint32_t>, Partition> partitions;
    // (group, topic, partition) -> (offset, metadata)
    std::map<std::tuple<std::string, std::string, std::uint32_t>,
             std::pair<std::uint64_t, std::string>>
        positions;

    friend bool operator==(const LogicalState&, const LogicalState&) = default;
};

// Groups whose positions populate_data_directory commits.
inline const std::vector<std::string> kFixtureGroups{"billing", "audit"};

// Creates `root` with the Broker and fills it: "orders" (fsync, 2
// partitions, 1 KiB segments, several sealed), "events" (os-buffered),
// "logs" (fsync, retention by size that has removed segments), "zipped"
// (fsync, every batch zstd-compressed), committed
// positions for kFixtureGroups, and enough metadata traffic for snapshots
// and compaction of the metadata log. The Broker is shut down on return.
void populate_data_directory(const std::filesystem::path& root);

// Opens `root` with the Broker (writing a new incarnation, as rivetd would)
// and reads everything back.
[[nodiscard]] LogicalState read_logical_state(const std::filesystem::path& root);

// Every regular file under `root`, LOCK included, mapped to its contents: the
// "nothing was modified" proof.
[[nodiscard]] std::map<std::string, std::string> snapshot_tree(const std::filesystem::path& root);

// Path of a partition directory, and of its segment files in offset order.
[[nodiscard]] std::filesystem::path partition_dir(const std::filesystem::path& root,
                                                  std::uint64_t topic_id, std::uint32_t partition);
[[nodiscard]] std::vector<std::filesystem::path> segment_files(const std::filesystem::path& dir);
// The base offset in a segment file's name.
[[nodiscard]] std::uint64_t segment_base(const std::filesystem::path& segment);

// A fully populated data directory, created once per test process. Tests
// copy it (copy_template) rather than modify it.
[[nodiscard]] const std::filesystem::path& template_data_directory();
void copy_template(const std::filesystem::path& to);

// A child process holding a data directory's LOCK, as a running rivetd would.
class LockHolder {
  public:
    explicit LockHolder(const std::filesystem::path& data_dir);
    LockHolder(const LockHolder&) = delete;
    LockHolder& operator=(const LockHolder&) = delete;
    ~LockHolder();

    [[nodiscard]] int pid() const noexcept { return pid_; }

  private:
    int pid_ = -1;
    int release_fd_ = -1;  // closing it lets the child exit
};

}  // namespace rivet::test
