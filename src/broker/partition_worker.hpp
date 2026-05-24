#pragma once

// Serialised, asynchronous access to one partition log, with group commit.
//
// Execution model: every writer operation (append, sync, roll, retention,
// close) runs on `strand_`, a strand of the broker's blocking-work pool, so
// the PartitionLog's single-writer rule holds and blocking disk I/O never
// runs on a network thread. Reads do not need the strand; the broker runs
// them directly on the pool.
//
// Group commit: an fsync-durability append writes its batch and then waits
// for the next sync. The first append after a sync posts one sync task behind
// whatever is already queued on the strand, so every append queued before it
// is covered by a single fdatasync. Waiters are woken through `sync_signal_`,
// a timer on the strand that is cancelled when a sync completes; all of this
// state is touched only on the strand.
//
// Lifetime: the worker is shared. Coroutines running on it hold a
// shared_ptr, so close() can return while a read is still finishing on the
// pool; the log stays valid until the last holder releases it.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>

#include <asio/awaitable.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/thread_pool.hpp>

#include <rivet/error.hpp>

#include "broker/data_notifier.hpp"
#include "broker/producer_state.hpp"
#include "observability/metrics.hpp"
#include "storage/partition_log.hpp"

namespace rivet::broker {

enum class AckLevel : std::uint8_t {
    durable = 0,  // fdatasync covered the batch (delivery.md state 4)
    written = 1,  // write(2) accepted the batch (state 3)
};

struct AppendAck {
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;
    AckLevel level = AckLevel::durable;
};

struct PartitionWorkerOptions {
    // Appends admitted but not yet completed. Beyond this the partition
    // answers resource_exhausted instead of queueing without bound.
    std::size_t max_pending_appends = 1024;
    std::size_t max_pending_bytes = 128ULL << 20U;
    // Background sync for os_buffered topics (delivery.md section 4).
    std::chrono::milliseconds os_buffered_sync_interval{1000};
    // How often time-based rolling and retention run.
    std::chrono::milliseconds maintenance_interval{10'000};
    // Write the active segment's recovery checkpoint (ADR 0007) once its
    // durable extent has grown by this many bytes since the last one, checked
    // at each maintenance pass, and on an orderly close. 0 disables them.
    std::uint64_t checkpoint_bytes = 8ULL << 20U;
    storage::RetentionPolicy retention;
    ProducerLimits producers{};
    // Receives the duration of every sync that had data to sync; may be
    // null. Shared by the partitions of a broker.
    obs::Histogram* sync_seconds = nullptr;
};

// Cumulative per-partition counters, read by the metrics collector. Relaxed
// atomics: each is independent and only ever increases.
struct PartitionCounters {
    std::atomic<std::uint64_t> acks_durable{0};
    std::atomic<std::uint64_t> acks_written{0};
    std::atomic<std::uint64_t> append_errors{0};
    std::atomic<std::uint64_t> syncs{0};
    std::atomic<std::uint64_t> sync_failures{0};
    std::atomic<std::uint64_t> retention_segments_removed{0};
    std::atomic<std::uint64_t> retention_bytes_removed{0};
    std::atomic<std::uint64_t> duplicates{0};
    std::atomic<std::uint64_t> checkpoints_written{0};
    std::atomic<std::uint64_t> checkpoint_failures{0};
};

struct MaintenanceReport {
    std::size_t segments_removed = 0;
    std::uint64_t bytes_removed = 0;
    bool checkpoint_written = false;
    std::vector<std::string> errors;
};

class PartitionWorker : public std::enable_shared_from_this<PartitionWorker> {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    using Executor = asio::thread_pool::executor_type;

    // `recovered_producers` comes from PartitionRecovery and seeds the
    // deduplication state.
    [[nodiscard]] static std::shared_ptr<PartitionWorker> create(
        std::unique_ptr<storage::PartitionLog> log, const Executor& pool,
        const PartitionWorkerOptions& options,
        std::span<const storage::ProducerBatch> recovered_producers = {});

    PartitionWorker(Passkey, std::unique_ptr<storage::PartitionLog> log, const Executor& pool,
                    const PartitionWorkerOptions& options,
                    std::span<const storage::ProducerBatch> recovered_producers);
    PartitionWorker(const PartitionWorker&) = delete;
    PartitionWorker& operator=(const PartitionWorker&) = delete;
    ~PartitionWorker() = default;

    // Appends a batch that passed record::validate_batch and completes once
    // the topic's acknowledgement level is reached. Must be awaited through
    // co_spawn on strand(); submit_append() does that and enforces the pending
    // limits. Errors: as PartitionLog::append and ::sync, plus the close
    // reason if the partition closes before the batch is acknowledged.
    [[nodiscard]] asio::awaitable<Result<AppendAck>> submit_append(Bytes batch,
                                                                   record::BatchHeader header);

    // Append ordering. Appends are applied in the order their turns were
    // reserved, so a caller that must do asynchronous work before appending
    // (the broker validates batches on the pool) reserves a turn first,
    // preserving the order in which requests arrived (delivery.md section 2).
    // Every reserved turn must be either submitted or released; a released
    // turn is skipped.
    [[nodiscard]] std::uint64_t reserve_append_turn() noexcept {
        return next_ticket_.fetch_add(1, std::memory_order_relaxed);
    }
    [[nodiscard]] asio::awaitable<Result<AppendAck>> submit_append(std::uint64_t turn, Bytes batch,
                                                                   record::BatchHeader header);
    void release_append_turn(std::uint64_t turn);

    // Starts the background sync (os_buffered) and maintenance loop.
    void start();

    // Stops accepting work and fails waiting appends with `reason`
    // (topic_deleted or unavailable). With `unavailable` (orderly shutdown)
    // unsynced data is synced first, so waiting appends are acknowledged if
    // that sync succeeds. Idempotent. Completes on the strand.
    [[nodiscard]] asio::awaitable<void> close(ErrorCode reason);

    // Runs one maintenance pass now (rolling and retention); used by the
    // periodic loop and by tests.
    [[nodiscard]] asio::awaitable<MaintenanceReport> run_maintenance();

    [[nodiscard]] const storage::PartitionLog& log() const noexcept { return *log_; }
    [[nodiscard]] DataNotifier& notifier() noexcept { return notifier_; }
    [[nodiscard]] Executor pool() const noexcept { return pool_; }
    [[nodiscard]] std::size_t pending_appends() const noexcept { return pending_appends_.load(); }
    [[nodiscard]] std::size_t pending_bytes() const noexcept { return pending_bytes_.load(); }
    [[nodiscard]] const PartitionCounters& counters() const noexcept { return counters_; }
    void set_retention(const storage::RetentionPolicy& retention);

  private:
    [[nodiscard]] asio::awaitable<Result<AppendAck>> append_on_strand(std::uint64_t turn,
                                                                      Bytes batch,
                                                                      record::BatchHeader header);
    void advance_turn();
    void run_sync();
    // Waits (on the strand) until a sync that began after this call has
    // finished. storage_failure if that sync failed; the close reason if the
    // partition closed first.
    [[nodiscard]] asio::awaitable<Status> wait_for_next_sync();
    [[nodiscard]] asio::awaitable<void> background_loop();
    [[nodiscard]] Error closed_error() const;
    // On the strand: writes a recovery checkpoint if the durable extent grew
    // by checkpoint_bytes since the last one (any growth when `closing`).
    // Returns whether one was written; failures are counted and reported.
    bool maybe_checkpoint(bool closing, std::vector<std::string>* errors);

    std::unique_ptr<storage::PartitionLog> log_;
    Executor pool_;
    asio::strand<Executor> strand_;
    PartitionWorkerOptions options_;
    DataNotifier notifier_;

    std::atomic<std::size_t> pending_appends_{0};
    std::atomic<std::size_t> pending_bytes_{0};
    std::atomic<std::uint64_t> next_ticket_{0};
    PartitionCounters counters_;

    // Strand-only state.
    asio::steady_timer sync_signal_;
    asio::steady_timer turn_signal_;    // woken whenever next_turn_ advances
    std::uint64_t next_turn_ = 0;       // the turn whose append may run now
    std::set<std::uint64_t> released_;  // turns released before they came up
    asio::steady_timer background_timer_;
    bool sync_scheduled_ = false;
    std::uint64_t started_sync_epoch_ = 0;    // last sync begun
    std::uint64_t completed_sync_epoch_ = 0;  // last sync finished (ok or failed)
    std::optional<std::uint64_t> failed_sync_epoch_;
    std::string sync_error_;
    bool closed_ = false;
    ProducerStateTable producers_;
    std::optional<storage::DurableExtent> last_checkpoint_;
    ErrorCode close_reason_ = ErrorCode::unavailable;
};

}  // namespace rivet::broker
