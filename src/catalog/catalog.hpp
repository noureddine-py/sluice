#pragma once

// The durable catalog: topics, their lifecycle, committed group positions and
// the server incarnation (docs/contracts/metadata.md).
//
// Thread-safe. Mutations are serialised by `write_mu_`; each one is checked
// against the current state, appended to the metadata log, synced, and only
// then applied to the in-memory state, so a reader never observes a change
// that a crash could undo. Readers take `state_mu_` shared and never wait for
// a sync. Lock order: write_mu_ before state_mu_.
//
// Mutating calls block on fdatasync and filesystem operations; the server
// calls them from its blocking-work pool, never from an I/O thread.
//
// A failed metadata-log write or sync moves the catalog to a sticky failed
// state: every later mutation returns `unavailable` and the server reports
// not ready (delivery contract section 10).

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "catalog/data_directory.hpp"
#include "catalog/metadata_codec.hpp"
#include "catalog/topic.hpp"
#include "storage/partition_log.hpp"

namespace rivet::catalog {

struct CatalogOptions {
    // Write a snapshot (and compact the metadata log) once this many bytes of
    // entries have been appended since the previous snapshot.
    std::uint64_t snapshot_after_bytes = 8ULL << 20U;
    std::uint64_t metadata_segment_bytes = 16ULL << 20U;
};

struct CatalogRecovery {
    bool snapshot_loaded = false;
    std::uint64_t snapshot_offset = 0;
    std::uint64_t entries_replayed = 0;
    std::uint64_t incarnation = 0;
    storage::PartitionRecovery log;
    std::vector<std::string> notes;
};

class Catalog {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Recovers the catalog from `dir` (whose lock the caller holds), records a
    // new incarnation, resumes interrupted topic deletions and removes
    // orphaned topic directories. Fails if the snapshot or metadata log cannot
    // be trusted; the server must not start in that case.
    [[nodiscard]] static Result<std::unique_ptr<Catalog>> open(DataDirectory& dir,
                                                               const Clock& clock,
                                                               const CatalogOptions& options,
                                                               CatalogRecovery& recovery);

    Catalog(Passkey, DataDirectory& dir, const Clock& clock, const CatalogOptions& options);
    Catalog(const Catalog&) = delete;
    Catalog& operator=(const Catalog&) = delete;
    ~Catalog() = default;

    [[nodiscard]] std::uint64_t incarnation() const;

    // Creates the topic's directories, then journals it. Errors:
    // invalid_argument, already_exists, topic_being_deleted, unavailable.
    [[nodiscard]] Result<TopicInfo> create_topic(std::string_view name, std::uint32_t partitions,
                                                 const TopicConfig& config);

    [[nodiscard]] Result<TopicInfo> update_topic_config(std::string_view name,
                                                        const TopicConfig& config);

    // First deletion phase: journals `deleting`. From the moment this returns
    // the topic is invisible to find_topic(name) for new work.
    // Errors: unknown_topic, topic_being_deleted, unavailable.
    [[nodiscard]] Result<TopicInfo> begin_delete_topic(std::string_view name);

    // Second phase, after the caller has closed the topic's partitions:
    // removes the files and journals `deleted`.
    [[nodiscard]] Status finish_delete_topic(std::uint64_t topic_id);

    // Active topics only.
    [[nodiscard]] std::optional<TopicInfo> find_topic(std::string_view name) const;
    // Active or deleting.
    [[nodiscard]] std::optional<TopicInfo> find_topic(std::uint64_t topic_id) const;
    [[nodiscard]] std::vector<TopicInfo> list_topics() const;

    // Persists positions for one group atomically. Validates names, topics,
    // partitions and metadata size; generation and membership checks are the
    // coordinator's job.
    [[nodiscard]] Status commit_offsets(std::string_view group,
                                        std::span<const OffsetCommit> commits);

    [[nodiscard]] std::optional<CommittedPosition> committed_position(
        std::string_view group, std::uint64_t topic_id, std::uint32_t partition) const;
    [[nodiscard]] std::vector<std::pair<PositionKey, CommittedPosition>> committed_positions(
        std::string_view group) const;

    [[nodiscard]] bool failed() const;
    [[nodiscard]] std::string failure_reason() const;

    // Writes a snapshot now and compacts the metadata log behind it.
    [[nodiscard]] Status snapshot();

    [[nodiscard]] CatalogState state_copy() const;

  private:
    [[nodiscard]] Status recover(CatalogRecovery& recovery);
    [[nodiscard]] Status cleanup_topic_directories(CatalogRecovery& recovery);
    // Requires write_mu_.
    [[nodiscard]] Status journal(const MetadataEntry& entry);
    [[nodiscard]] Status snapshot_locked();
    [[nodiscard]] Status remove_topic_files(std::uint64_t topic_id);
    [[nodiscard]] Status finish_delete_locked(std::uint64_t topic_id);
    [[nodiscard]] Status check_writable() const;

    DataDirectory* dir_;
    io::FileSystem* fs_;
    const Clock* clock_;
    const CatalogOptions options_;

    mutable std::mutex write_mu_;
    std::unique_ptr<storage::PartitionLog> log_;
    std::uint64_t bytes_since_snapshot_ = 0;
    // Set under write_mu_; atomic so health checks never wait behind a sync.
    std::atomic<bool> failed_{false};
    std::string last_snapshot_error_;

    mutable std::shared_mutex state_mu_;
    CatalogState state_;
    std::string failure_reason_;  // guarded by state_mu_
};

}  // namespace rivet::catalog
