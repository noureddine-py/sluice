#include "broker/partition_worker.hpp"

#include <asio/co_spawn.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet::broker {

std::shared_ptr<PartitionWorker> PartitionWorker::create(
    std::unique_ptr<storage::PartitionLog> log, const Executor& pool,
    const PartitionWorkerOptions& options,
    std::span<const storage::ProducerBatch> recovered_producers) {
    return std::make_shared<PartitionWorker>(Passkey{}, std::move(log), pool, options,
                                             recovered_producers);
}

PartitionWorker::PartitionWorker(Passkey, std::unique_ptr<storage::PartitionLog> log,
                                 const Executor& pool, const PartitionWorkerOptions& options,
                                 std::span<const storage::ProducerBatch> recovered_producers)
    : log_(std::move(log)),
      pool_(pool),
      strand_(asio::make_strand(pool)),
      options_(options),
      sync_signal_(strand_, asio::steady_timer::time_point::max()),
      turn_signal_(strand_, asio::steady_timer::time_point::max()),
      background_timer_(strand_),
      producers_(options.producers) {
    producers_.rebuild(recovered_producers, SteadyClock::now());
}

Error PartitionWorker::closed_error() const {
    return make_error(close_reason_, "partition {} is closed",
                      log_->directory().filename().string());
}

asio::awaitable<Result<AppendAck>> PartitionWorker::submit_append(Bytes batch,
                                                                  record::BatchHeader header) {
    const std::uint64_t turn = reserve_append_turn();
    co_return co_await submit_append(turn, std::move(batch), header);
}

asio::awaitable<Result<AppendAck>> PartitionWorker::submit_append(std::uint64_t turn, Bytes batch,
                                                                  record::BatchHeader header) {
    auto self = shared_from_this();
    const std::size_t size = batch.size();
    // Admission: both counters are raised first and released by the guard on
    // every path, so concurrent submitters can never jointly exceed a limit
    // and a rejected append never leaves the counters skewed.
    struct Admission {
        PartitionWorker* worker;
        std::size_t bytes;
        ~Admission() {
            worker->pending_appends_.fetch_sub(1);
            worker->pending_bytes_.fetch_sub(bytes);
        }
    };
    const std::size_t appends = pending_appends_.fetch_add(1) + 1;
    const std::size_t bytes = pending_bytes_.fetch_add(size) + size;
    const Admission admission{this, size};
    if (appends > options_.max_pending_appends || bytes > options_.max_pending_bytes) {
        release_append_turn(turn);
        co_return make_error(ErrorCode::resource_exhausted,
                             "partition append queue is full ({} appends, {} bytes pending)",
                             appends - 1, bytes - size);
    }
    co_return co_await asio::co_spawn(strand_, append_on_strand(turn, std::move(batch), header),
                                      asio::use_awaitable);
}

void PartitionWorker::release_append_turn(std::uint64_t turn) {
    asio::post(strand_, [self = shared_from_this(), turn] {
        if (turn == self->next_turn_) {
            self->advance_turn();
        } else if (turn > self->next_turn_) {
            self->released_.insert(turn);
        }
    });
}

void PartitionWorker::advance_turn() {
    ++next_turn_;
    while (released_.erase(next_turn_) != 0) {
        ++next_turn_;
    }
    turn_signal_.cancel();
}

asio::awaitable<Status> PartitionWorker::wait_for_next_sync() {
    auto self = shared_from_this();
    // Every sync that begins after this point covers everything written
    // before it.
    const std::uint64_t needed_epoch = started_sync_epoch_ + 1;
    if (!sync_scheduled_) {
        sync_scheduled_ = true;
        asio::post(strand_, [self] { self->run_sync(); });
    }
    while (completed_sync_epoch_ < needed_epoch && !closed_) {
        asio::error_code ignored;
        co_await sync_signal_.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
    }
    if (completed_sync_epoch_ < needed_epoch) {
        // Closed before the covering sync ran: durability is unknown.
        co_return closed_error();
    }
    if (failed_sync_epoch_ && needed_epoch >= *failed_sync_epoch_) {
        co_return make_error(ErrorCode::storage_failure, "sync failed: {}", sync_error_);
    }
    co_return Status{};
}

asio::awaitable<Result<AppendAck>> PartitionWorker::append_on_strand(std::uint64_t turn,
                                                                     Bytes batch,
                                                                     record::BatchHeader header) {
    auto self = shared_from_this();
    while (!closed_ && next_turn_ != turn) {
        asio::error_code ignored;
        co_await turn_signal_.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
    }
    if (closed_) {
        co_return closed_error();
    }
    // It is this append's turn. Every path below hands the turn on before it
    // can suspend again, so later appends never wait behind a sync.
    struct Turn {
        PartitionWorker* worker;
        bool passed = false;
        void pass() {
            if (!passed) {
                passed = true;
                worker->advance_turn();
            }
        }
        ~Turn() { pass(); }
    } current_turn{this};
    const AckLevel level = log_->durability() == storage::Durability::os_buffered
                               ? AckLevel::written
                               : AckLevel::durable;

    if (header.producer) {
        RIVET_ASSIGN_OR_CO_RETURN(const DedupDecision decision,
                                  producers_.check(*header.producer, header.record_count));
        if (decision.duplicate) {
            counters_.duplicates.fetch_add(1, std::memory_order_relaxed);
            // A retry is never acknowledged more strongly than its original:
            // if the original is written but not yet visible, wait for the
            // sync that covers it.
            current_turn.pass();
            if (decision.base_offset + decision.record_count > log_->offsets().high_watermark) {
                RIVET_CO_TRY(co_await wait_for_next_sync());
            }
            co_return AppendAck{.base_offset = decision.base_offset,
                                .record_count = decision.record_count,
                                .level = level};
        }
    }

    Result<storage::AppendResult> appended = log_->append(batch, header);
    if (!appended.ok()) {
        counters_.append_errors.fetch_add(1, std::memory_order_relaxed);
        co_return std::move(appended).error();
    }
    if (header.producer) {
        producers_.record(*header.producer, appended->base_offset, appended->record_count,
                          SteadyClock::now());
    }
    const AppendAck ack{.base_offset = appended->base_offset,
                        .record_count = appended->record_count,
                        .level = level};
    current_turn.pass();
    if (appended->visible) {
        notifier_.notify(log_->offsets().high_watermark);
        counters_.acks_written.fetch_add(1, std::memory_order_relaxed);
        co_return ack;
    }
    if (Status synced = co_await wait_for_next_sync(); !synced.ok()) {
        if (synced.code() == ErrorCode::storage_failure) {
            co_return make_error(ErrorCode::storage_failure,
                                 "batch at offset {} was written but its sync failed: {}",
                                 ack.base_offset, sync_error_);
        }
        co_return std::move(synced).error();
    }
    counters_.acks_durable.fetch_add(1, std::memory_order_relaxed);
    co_return ack;
}

void PartitionWorker::run_sync() {
    sync_scheduled_ = false;
    const std::uint64_t epoch = ++started_sync_epoch_;
    if (!failed_sync_epoch_) {
        counters_.syncs.fetch_add(1, std::memory_order_relaxed);
        const bool had_data = log_->has_unsynced_data();
        const auto started = std::chrono::steady_clock::now();
        const Status synced = log_->sync();
        if (had_data && options_.sync_seconds != nullptr) {
            options_.sync_seconds->observe(
                std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count());
        }
        if (!synced.ok()) {
            counters_.sync_failures.fetch_add(1, std::memory_order_relaxed);
            failed_sync_epoch_ = epoch;
            sync_error_ = synced.error().message();
        }
    }
    completed_sync_epoch_ = epoch;
    sync_signal_.cancel();
    if (!failed_sync_epoch_) {
        notifier_.notify(log_->offsets().high_watermark);
    }
}

void PartitionWorker::start() {
    // The loop ends when close() cancels its timer. It does not throw except
    // on allocation failure, which is not survivable here.
    asio::co_spawn(strand_, background_loop(), [](const std::exception_ptr& error) {
        RIVET_ASSERT(error == nullptr, "partition background loop terminated by an exception");
    });
}

asio::awaitable<void> PartitionWorker::background_loop() {
    auto self = shared_from_this();
    auto next_maintenance = std::chrono::steady_clock::now() + options_.maintenance_interval;
    while (!closed_) {
        background_timer_.expires_after(options_.os_buffered_sync_interval);
        asio::error_code ec;
        co_await background_timer_.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        if (closed_) {
            break;
        }
        // Background sync bounds the os_buffered loss window; for fsync
        // topics there is never unsynced data outside a pending append.
        if (log_->has_unsynced_data() && !sync_scheduled_) {
            run_sync();
        }
        if (std::chrono::steady_clock::now() >= next_maintenance) {
            (void)co_await run_maintenance();
            next_maintenance = std::chrono::steady_clock::now() + options_.maintenance_interval;
        }
    }
}

asio::awaitable<MaintenanceReport> PartitionWorker::run_maintenance() {
    auto self = shared_from_this();
    co_await asio::post(strand_, asio::use_awaitable);
    MaintenanceReport report;
    if (closed_ || log_->state() == storage::PartitionState::failed) {
        co_return report;
    }
    producers_.expire(SteadyClock::now());
    if (Status rolled = log_->roll_if_due(); !rolled.ok()) {
        report.errors.push_back(rolled.error().to_string());
    }
    if (Result<storage::RetentionResult> removed = log_->apply_retention(options_.retention);
        removed.ok()) {
        report.segments_removed = removed->segments_removed;
        report.bytes_removed = removed->bytes_removed;
        counters_.retention_segments_removed.fetch_add(removed->segments_removed,
                                                       std::memory_order_relaxed);
        counters_.retention_bytes_removed.fetch_add(removed->bytes_removed,
                                                    std::memory_order_relaxed);
        report.errors.insert(report.errors.end(), removed->errors.begin(), removed->errors.end());
    } else {
        report.errors.push_back(removed.error().to_string());
    }
    report.checkpoint_written = maybe_checkpoint(false, &report.errors);
    co_return report;
}

bool PartitionWorker::maybe_checkpoint(bool closing, std::vector<std::string>* errors) {
    if (options_.checkpoint_bytes == 0 || log_->state() == storage::PartitionState::failed) {
        return false;
    }
    const storage::DurableExtent extent = log_->durable_extent();
    const bool same_segment =
        last_checkpoint_ && last_checkpoint_->segment_base == extent.segment_base;
    const std::uint64_t grown =
        extent.position - (same_segment ? last_checkpoint_->position : storage::kSegmentHeaderSize);
    if (grown == 0 || (!closing && grown < options_.checkpoint_bytes)) {
        return false;
    }
    if (Status written = log_->write_checkpoint(producers_.batches()); !written.ok()) {
        // Harmless for correctness: recovery then scans the segment in full.
        counters_.checkpoint_failures.fetch_add(1, std::memory_order_relaxed);
        if (errors != nullptr) {
            errors->push_back("recovery checkpoint: " + written.error().to_string());
        }
        return false;
    }
    last_checkpoint_ = extent;
    counters_.checkpoints_written.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void PartitionWorker::set_retention(const storage::RetentionPolicy& retention) {
    asio::post(strand_,
               [self = shared_from_this(), retention] { self->options_.retention = retention; });
}

asio::awaitable<void> PartitionWorker::close(ErrorCode reason) {
    auto self = shared_from_this();
    co_await asio::post(strand_, asio::use_awaitable);
    if (closed_) {
        co_return;
    }
    // An orderly shutdown makes os_buffered data durable before closing, and
    // completes any fsync appends still waiting for their sync. A deleted
    // topic's data is about to be removed, so it is not synced.
    if (reason == ErrorCode::unavailable) {
        if (log_->has_unsynced_data()) {
            run_sync();
        }
        // So the next start scans almost nothing of the active segment.
        (void)maybe_checkpoint(true, nullptr);
    }
    closed_ = true;
    close_reason_ = reason;
    sync_signal_.cancel();
    turn_signal_.cancel();
    background_timer_.cancel();
    notifier_.notify_all();
}

}  // namespace rivet::broker
