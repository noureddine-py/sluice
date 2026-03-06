#pragma once

// The broker: the server's storage-side service. It owns the data directory,
// catalog, partition workers and group coordinator, and offers the operations
// the network layer dispatches to. It knows nothing about sockets or the wire
// format; requests and responses use domain types.
//
// Threading:
// * Operations returning asio::awaitable may be awaited from any executor
//   (normally a session's). Blocking work (catalog mutations, reads, syncs)
//   is moved to the broker's own thread pool; the awaiting coroutine resumes
//   on its original executor.
// * Plain functions are non-blocking and safe from any thread.
// * `topics_mu_` (shared) guards the topic registry and is never held across
//   a suspension point or blocking call.
//
// Shutdown: shutdown() stops the maintenance loops, closes every partition
// (syncing os_buffered data first) and joins the pool. Callers must have
// stopped issuing operations; the server drains sessions before calling it.

#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <vector>

#include <asio/awaitable.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/thread_pool.hpp>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "broker/partition_worker.hpp"
#include "catalog/catalog.hpp"
#include "catalog/data_directory.hpp"
#include "consumer/group_coordinator.hpp"
#include "observability/metrics.hpp"
#include "record/batch_format.hpp"

namespace rivet::broker {

// A consistent view of the whole broker for an online backup: the catalog
// state at one instant, and for every partition of every topic active in
// it, the visible records pinned at a later instant. Because high
// watermarks only grow, every committed consumer position in the catalog
// lies at or below its partition's pinned high watermark. Partitions are
// pinned one after another, not atomically together: like the delivery
// contract, a backup orders records within a partition only.
struct BackupCapture {
    catalog::Snapshot catalog;
    struct Partition {
        std::uint64_t topic_id = 0;
        std::uint32_t partition = 0;
        storage::PinnedLog log{};
    };
    std::vector<Partition> partitions{};  // by topic id, then index
};

struct BrokerConfig {
    std::filesystem::path data_dir{};
    bool create_data_dir = false;
    std::size_t storage_threads = 4;
    catalog::CatalogOptions catalog{};
    consumer::CoordinatorLimits groups{};
    PartitionWorkerOptions partition{};
    // Per-record limits applied to every topic; each topic's max_batch_bytes
    // replaces max_batch_bytes.
    record::BatchLimits record_limits{};
    std::chrono::milliseconds max_fetch_wait{30'000};
    std::chrono::milliseconds session_sweep_interval{500};
};

struct BrokerRecovery {
    catalog::CatalogRecovery catalog{};
    std::size_t partitions_opened = 0;
    std::size_t partitions_failed = 0;
    // Active segments recovered from a recovery checkpoint (ADR 0007), and
    // the bytes of active segments recovery scanned in total.
    std::size_t partitions_from_checkpoint = 0;
    std::uint64_t active_bytes_scanned = 0;
    std::vector<std::string> notes{};  // per-partition recovery events
};

struct PartitionStatus {
    std::uint32_t index = 0;
    storage::PartitionOffsets offsets{};
    storage::PartitionState state = storage::PartitionState::healthy;
    std::string failure_reason{};
    std::uint64_t size_bytes = 0;
};

struct TopicDescription {
    catalog::TopicInfo info{};
    std::vector<PartitionStatus> partitions{};
};

struct FetchResult {
    Bytes batches{};  // whole batches; empty if nothing arrived before the deadline
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
};

enum class OffsetQuery : std::uint8_t { earliest, latest, timestamp };

struct ListOffsetsResult {
    std::optional<std::uint64_t> offset{};
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;
};

struct CommitEntry {
    std::string topic{};
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
    std::string metadata{};
};

struct CommittedEntry {
    std::string topic{};
    std::uint32_t partition = 0;
    std::optional<std::uint64_t> offset{};
    std::string metadata{};
};

struct ProducerIdentity {
    std::uint64_t producer_id = 0;
    std::uint16_t producer_epoch = 0;
};

struct HealthReport {
    bool live = true;
    bool ready = false;
    std::vector<std::string> not_ready_reasons{};
    std::uint64_t incarnation = 0;
    std::size_t topics = 0;
    std::size_t partitions = 0;
    std::size_t failed_partitions = 0;
    std::size_t group_members = 0;
};

class Broker {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Opens (or creates, if configured) the data directory, recovers the
    // catalog and every partition. Fails only if the server must not start:
    // lock held elsewhere, unsupported format, damaged catalog.
    [[nodiscard]] static Result<std::unique_ptr<Broker>> open(const BrokerConfig& config,
                                                              const Clock& clock,
                                                              BrokerRecovery& recovery);

    Broker(Passkey, const BrokerConfig& config, const Clock& clock);
    Broker(const Broker&) = delete;
    Broker& operator=(const Broker&) = delete;
    ~Broker();

    // Starts partition background loops and the group session sweep.
    void start();
    // Idempotent; blocks until the pool has drained.
    void shutdown();

    // ---- topics ----
    [[nodiscard]] asio::awaitable<Result<TopicDescription>> create_topic(
        std::string name, std::uint32_t partitions, catalog::TopicConfig config);
    [[nodiscard]] asio::awaitable<Result<TopicDescription>> update_topic_config(
        std::string name, catalog::TopicConfig config);
    // Two-phase: journals the deletion, closes the partitions (failing their
    // queued work with topic_deleted), then removes the files.
    [[nodiscard]] asio::awaitable<Status> delete_topic(std::string name);
    [[nodiscard]] Result<TopicDescription> describe_topic(std::string_view name) const;
    [[nodiscard]] std::vector<catalog::TopicInfo> list_topics(std::string_view prefix) const;

    // ---- data ----
    // Validates the batch (checksum, structure, topic and record limits) and
    // appends it; completes at the topic's acknowledgement level.
    [[nodiscard]] asio::awaitable<Result<AppendAck>> publish(std::string topic,
                                                             std::uint32_t partition, Bytes batch);
    // Reads up to `max_bytes` (at least one batch if any is available), waiting
    // up to `max_wait` for data when the offset is at the HWM. A response larger
    // than `max_response_bytes` fails with record_too_large.
    [[nodiscard]] asio::awaitable<Result<FetchResult>> fetch(
        std::string topic, std::uint32_t partition, std::uint64_t offset, std::uint32_t max_bytes,
        std::chrono::milliseconds max_wait, std::uint32_t max_response_bytes);
    [[nodiscard]] asio::awaitable<Result<ListOffsetsResult>> list_offsets(
        std::string topic, std::uint32_t partition, OffsetQuery query, std::int64_t timestamp_ms);

    // Allocates an id for a deduplicating producer (delivery.md section 7).
    [[nodiscard]] ProducerIdentity init_producer();

    // ---- consumer groups ----
    [[nodiscard]] Result<consumer::JoinResult> join_group(
        std::string_view group, std::string_view member_id, const std::vector<std::string>& topics,
        std::chrono::milliseconds session_timeout);
    [[nodiscard]] Status heartbeat(std::string_view group, std::string_view member_id,
                                   std::uint64_t generation);
    [[nodiscard]] Status leave_group(std::string_view group, std::string_view member_id);
    // Fencing (consumer-groups.md section 4) and the offset <= HWM check, then
    // a durable catalog write, all before completing.
    [[nodiscard]] asio::awaitable<Status> commit_offsets(std::string group, std::string member_id,
                                                         std::uint64_t generation,
                                                         std::vector<CommitEntry> entries);
    // An empty `partitions` list means every partition the group has committed.
    [[nodiscard]] Result<std::vector<CommittedEntry>> fetch_committed_offsets(
        std::string_view group,
        const std::vector<std::pair<std::string, std::uint32_t>>& partitions) const;
    [[nodiscard]] std::optional<consumer::GroupDescription> describe_group(
        std::string_view group) const;

    // ---- operations ----
    // Captures the state an online backup copies. Holds off topic creation,
    // deletion and configuration changes for the duration of the capture
    // only (no data is copied here); publishes, fetches and offset commits
    // continue. partition_unavailable if any partition has failed, so a
    // backup never silently lacks a partition; unavailable if the catalog
    // has failed.
    [[nodiscard]] Result<BackupCapture> capture_backup();

    [[nodiscard]] HealthReport health() const;
    // Emits storage, queue, group and lag metrics at scrape time. Series are
    // labelled by topic (operator-bounded), never by partition or member;
    // consumer lag is limited to `kMaxLagSeries` (group, topic) pairs.
    void collect_metrics(obs::MetricsWriter& out) const;
    static constexpr std::size_t kMaxLagSeries = 1000;
    [[nodiscard]] std::uint64_t incarnation() const;
    [[nodiscard]] const std::filesystem::path& data_directory() const noexcept {
        return dir_->root();
    }
    [[nodiscard]] const Clock& clock() const noexcept { return *clock_; }
    [[nodiscard]] asio::thread_pool::executor_type blocking_executor() noexcept {
        return pool_.get_executor();
    }

  private:
    struct TopicRuntime {
        catalog::TopicInfo info;
        std::vector<std::shared_ptr<PartitionWorker>> partitions;
        record::BatchLimits limits;
        std::atomic<bool> deleting{false};
    };

    [[nodiscard]] Status recover(BrokerRecovery& recovery);
    [[nodiscard]] Result<std::shared_ptr<TopicRuntime>> open_topic(const catalog::TopicInfo& info,
                                                                   BrokerRecovery* recovery);
    [[nodiscard]] Result<std::shared_ptr<TopicRuntime>> find_runtime(std::string_view topic) const;
    [[nodiscard]] Result<std::shared_ptr<PartitionWorker>> find_partition(
        std::string_view topic, std::uint32_t partition) const;
    [[nodiscard]] TopicDescription describe(const TopicRuntime& runtime) const;
    [[nodiscard]] PartitionWorkerOptions worker_options(const catalog::TopicConfig& config) const;
    [[nodiscard]] asio::awaitable<void> sweep_loop();

    const BrokerConfig config_;
    const Clock* clock_;
    asio::thread_pool pool_;

    std::unique_ptr<catalog::DataDirectory> dir_;
    std::unique_ptr<catalog::Catalog> catalog_;
    std::unique_ptr<consumer::GroupCoordinator> coordinator_;

    mutable std::shared_mutex topics_mu_;
    std::map<std::string, std::shared_ptr<TopicRuntime>, std::less<>> topics_;

    asio::strand<asio::thread_pool::executor_type> sweep_strand_;
    asio::steady_timer sweep_timer_;  // used only on sweep_strand_
    std::atomic<std::uint64_t> next_producer_{0};
    std::atomic<bool> stopping_{false};
    std::atomic<bool> stopped_{false};
};

}  // namespace rivet::broker
