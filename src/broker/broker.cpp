#include "broker/broker.hpp"

#include <algorithm>
#include <format>
#include <future>

#include <asio/bind_cancellation_slot.hpp>
#include <asio/co_spawn.hpp>
#include <asio/redirect_error.hpp>
#include <asio/this_coro.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/use_future.hpp>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet::broker {
namespace {

// Runs a blocking callable inside a coroutine; spawned on the pool so the
// caller's executor is never blocked.
template <typename F>
asio::awaitable<std::invoke_result_t<F&>> run_blocking(F f) {
    co_return f();
}

// Blocking work cannot be interrupted, so the caller's cancellation is not
// forwarded to it: emitting it from the caller's executor while the pool
// thread reads the cancellation state would be a data race (TSan found one at
// shutdown). The caller still records the cancellation and checks for it once
// the work completes.
template <typename F>
asio::awaitable<std::invoke_result_t<F&>> on_pool(asio::thread_pool& pool, F f) {
    co_return co_await asio::co_spawn(
        pool, run_blocking(std::move(f)),
        asio::bind_cancellation_slot(asio::cancellation_slot(), asio::use_awaitable));
}

constexpr std::size_t kMaxCommitEntries = 10'000;

}  // namespace

Broker::Broker(Passkey, const BrokerConfig& config, const Clock& clock)
    : config_(config),
      clock_(&clock),
      pool_(std::max<std::size_t>(config.storage_threads, 1)),
      sweep_strand_(asio::make_strand(pool_.get_executor())),
      sweep_timer_(sweep_strand_) {}

Broker::~Broker() {
    shutdown();
}

Result<std::unique_ptr<Broker>> Broker::open(const BrokerConfig& config, const Clock& clock,
                                             BrokerRecovery& recovery) {
    RIVET_TRY(config.record_limits.validate());
    auto broker = std::make_unique<Broker>(Passkey{}, config, clock);
    if (Status recovered = broker->recover(recovery); !recovered.ok()) {
        broker->shutdown();
        return std::move(recovered).error();
    }
    return broker;
}

Status Broker::recover(BrokerRecovery& recovery) {
    RIVET_ASSIGN_OR_RETURN(
        dir_, catalog::DataDirectory::open(io::posix_file_system(), config_.data_dir,
                                           config_.create_data_dir
                                               ? catalog::DataDirectoryMode::create_if_missing
                                               : catalog::DataDirectoryMode::open_existing));
    RIVET_ASSIGN_OR_RETURN(
        catalog_, catalog::Catalog::open(*dir_, *clock_, config_.catalog, recovery.catalog));
    coordinator_ = std::make_unique<consumer::GroupCoordinator>(
        *clock_, catalog_->incarnation(), config_.groups,
        [this](std::string_view topic) -> std::optional<std::uint32_t> {
            const std::shared_lock lock(topics_mu_);
            const auto it = topics_.find(topic);
            if (it == topics_.end() || it->second->deleting.load()) {
                return std::nullopt;
            }
            // The partitions being served: a growth is visible here only once
            // its partitions can take requests.
            return static_cast<std::uint32_t>(it->second->partitions->size());
        });

    // Partitions recover in parallel on the pool; each open is independent.
    std::vector<std::future<Result<std::shared_ptr<TopicRuntime>>>> opening;
    std::vector<std::unique_ptr<BrokerRecovery>> reports;
    for (const catalog::TopicInfo& info : catalog_->list_topics()) {
        if (info.state != catalog::TopicState::active) {
            continue;
        }
        auto report = std::make_unique<BrokerRecovery>();
        BrokerRecovery* raw = report.get();
        reports.push_back(std::move(report));
        opening.push_back(
            asio::co_spawn(pool_, run_blocking([this, info, raw] { return open_topic(info, raw); }),
                           asio::use_future));
    }
    for (std::size_t i = 0; i < opening.size(); ++i) {
        RIVET_ASSIGN_OR_RETURN(std::shared_ptr<TopicRuntime> runtime, opening[i].get());
        recovery.partitions_opened += reports[i]->partitions_opened;
        recovery.partitions_failed += reports[i]->partitions_failed;
        recovery.partitions_from_checkpoint += reports[i]->partitions_from_checkpoint;
        recovery.active_bytes_scanned += reports[i]->active_bytes_scanned;
        recovery.notes.insert(recovery.notes.end(), reports[i]->notes.begin(),
                              reports[i]->notes.end());
        const std::unique_lock lock(topics_mu_);
        const std::string name = runtime->info->name;
        topics_.emplace(name, std::move(runtime));
    }
    return {};
}

PartitionWorkerOptions Broker::worker_options(const catalog::TopicConfig& config) {
    PartitionWorkerOptions options = config_.partition;
    options.retention = config.retention_policy();
    options.sync_seconds = &sync_seconds_;
    return options;
}

Result<Broker::PartitionSet> Broker::open_partitions(const catalog::TopicInfo& info,
                                                     std::uint32_t first,
                                                     BrokerRecovery* recovery) {
    const PartitionWorkerOptions options = worker_options(info.config);
    PartitionSet partitions;
    partitions.reserve(info.partitions - std::min(first, info.partitions));
    for (std::uint32_t p = first; p < info.partitions; ++p) {
        storage::PartitionRecovery rec;
        RIVET_ASSIGN_OR_RETURN(
            std::unique_ptr<storage::PartitionLog> log,
            storage::PartitionLog::open(io::posix_file_system(), dir_->partition_dir(info.id, p),
                                        info.config.partition_config(), *clock_, rec));
        if (recovery != nullptr) {
            ++recovery->partitions_opened;
            if (log->state() == storage::PartitionState::failed) {
                ++recovery->partitions_failed;
            }
            recovery->partitions_from_checkpoint += rec.checkpoint_used ? 1 : 0;
            recovery->active_bytes_scanned += rec.active_scanned_bytes;
            for (const std::string& note : rec.notes) {
                recovery->notes.push_back(std::format("{}/{}: {}", info.name, p, note));
            }
        }
        partitions.push_back(PartitionWorker::create(std::move(log), pool_.get_executor(), options,
                                                     rec.producer_batches));
    }
    return partitions;
}

Result<std::shared_ptr<Broker::TopicRuntime>> Broker::open_topic(const catalog::TopicInfo& info,
                                                                 BrokerRecovery* recovery) {
    RIVET_ASSIGN_OR_RETURN(PartitionSet partitions, open_partitions(info, 0, recovery));
    auto runtime = std::make_shared<TopicRuntime>();
    runtime->info = std::make_shared<const catalog::TopicInfo>(info);
    runtime->partitions = std::make_shared<const PartitionSet>(std::move(partitions));
    runtime->limits = config_.record_limits;
    runtime->limits.max_batch_bytes = info.config.max_batch_bytes;
    return runtime;
}

void Broker::start() {
    {
        const std::shared_lock lock(topics_mu_);
        for (const auto& [name, runtime] : topics_) {
            for (const auto& worker : *runtime->partitions) {
                worker->start();
            }
        }
    }
    asio::co_spawn(sweep_strand_, sweep_loop(), [](const std::exception_ptr& error) {
        RIVET_ASSERT(error == nullptr, "group session sweep terminated by an exception");
    });
}

asio::awaitable<void> Broker::sweep_loop() {
    while (!stopping_.load()) {
        sweep_timer_.expires_after(config_.session_sweep_interval);
        asio::error_code ec;
        co_await sweep_timer_.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        if (stopping_.load()) {
            break;
        }
        coordinator_->expire_sessions();
    }
}

void Broker::shutdown() {
    if (stopped_.exchange(true)) {
        return;
    }
    stopping_.store(true);
    asio::post(sweep_strand_, [this] { sweep_timer_.cancel(); });
    std::vector<std::shared_ptr<PartitionWorker>> workers;
    {
        const std::shared_lock lock(topics_mu_);
        for (const auto& [name, runtime] : topics_) {
            workers.insert(workers.end(), runtime->partitions->begin(), runtime->partitions->end());
        }
    }
    std::vector<std::future<void>> closing;
    closing.reserve(workers.size());
    for (const auto& worker : workers) {
        closing.push_back(
            asio::co_spawn(pool_, worker->close(ErrorCode::unavailable), asio::use_future));
    }
    for (auto& f : closing) {
        f.get();
    }
    pool_.join();
}

Broker::TopicView Broker::view_of(const std::shared_ptr<TopicRuntime>& runtime) {
    return TopicView{.runtime = runtime,
                     .info = runtime->info,
                     .partitions = runtime->partitions,
                     .limits = runtime->limits};
}

Result<Broker::TopicView> Broker::find_view(std::string_view topic) const {
    const std::shared_lock lock(topics_mu_);
    const auto it = topics_.find(topic);
    if (it == topics_.end()) {
        return make_error(ErrorCode::unknown_topic, "topic '{}' does not exist", topic);
    }
    if (it->second->deleting.load()) {
        return make_error(ErrorCode::topic_deleted, "topic '{}' is being deleted", topic);
    }
    return view_of(it->second);
}

Result<std::shared_ptr<PartitionWorker>> Broker::find_partition(std::string_view topic,
                                                                std::uint32_t partition) const {
    RIVET_ASSIGN_OR_RETURN(const TopicView view, find_view(topic));
    if (partition >= view.partitions->size()) {
        return make_error(ErrorCode::unknown_partition, "topic '{}' has {} partitions, not {}",
                          topic, view.partitions->size(), partition);
    }
    return (*view.partitions)[partition];
}

TopicDescription Broker::describe(const TopicView& view) const {
    TopicDescription out;
    out.info = *view.info;
    const PartitionSet& partitions = *view.partitions;
    for (std::uint32_t p = 0; p < partitions.size(); ++p) {
        const storage::PartitionLog& log = partitions[p]->log();
        out.partitions.push_back(PartitionStatus{.index = p,
                                                 .offsets = log.offsets(),
                                                 .state = log.state(),
                                                 .failure_reason = log.failure_reason(),
                                                 .size_bytes = log.size_bytes()});
    }
    return out;
}

asio::awaitable<Result<TopicDescription>> Broker::create_topic(std::string name,
                                                               std::uint32_t partitions,
                                                               catalog::TopicConfig config) {
    RIVET_ASSIGN_OR_CO_RETURN(
        const TopicView view,
        co_await on_pool(pool_, [this, &name, partitions, &config]() -> Result<TopicView> {
            const std::scoped_lock admin(admin_mu_);
            RIVET_ASSIGN_OR_RETURN(const catalog::TopicInfo info,
                                   catalog_->create_topic(name, partitions, config));
            RIVET_ASSIGN_OR_RETURN(std::shared_ptr<TopicRuntime> runtime,
                                   open_topic(info, nullptr));
            for (const auto& worker : *runtime->partitions) {
                worker->start();
            }
            const std::unique_lock lock(topics_mu_);
            topics_.insert_or_assign(info.name, runtime);
            return view_of(runtime);
        }));
    co_return describe(view);
}

asio::awaitable<Result<TopicDescription>> Broker::update_topic_config(std::string name,
                                                                      catalog::TopicConfig config) {
    RIVET_ASSIGN_OR_CO_RETURN(
        const TopicView view,
        co_await on_pool(pool_, [this, &name, &config]() -> Result<TopicView> {
            const std::scoped_lock admin(admin_mu_);
            RIVET_ASSIGN_OR_RETURN(const TopicView current, find_view(name));
            RIVET_ASSIGN_OR_RETURN(const catalog::TopicInfo info,
                                   catalog_->update_topic_config(name, config));
            // Retention changes apply to running partitions; durability and
            // segment size are immutable (the catalog refuses them).
            for (const auto& worker : *current.partitions) {
                worker->set_retention(info.config.retention_policy());
            }
            const std::unique_lock lock(topics_mu_);
            current.runtime->info = std::make_shared<const catalog::TopicInfo>(info);
            current.runtime->limits.max_batch_bytes = info.config.max_batch_bytes;
            return view_of(current.runtime);
        }));
    co_return describe(view);
}

asio::awaitable<Result<TopicDescription>> Broker::add_partitions(std::string name,
                                                                 std::uint32_t partitions) {
    RIVET_ASSIGN_OR_CO_RETURN(
        const TopicView view,
        co_await on_pool(pool_, [this, &name, partitions]() -> Result<TopicView> {
            const std::scoped_lock admin(admin_mu_);
            RIVET_ASSIGN_OR_RETURN(const TopicView current, find_view(name));
            RIVET_ASSIGN_OR_RETURN(const catalog::TopicInfo info,
                                   catalog_->add_partitions(name, partitions));
            // Under admin_mu_ the runtime serves every partition the catalog
            // had, unless an earlier growth failed to open its partitions;
            // starting from what is served opens those too.
            const auto served = static_cast<std::uint32_t>(current.partitions->size());
            Result<PartitionSet> opened = open_partitions(info, served, nullptr);
            if (!opened.ok()) {
                return with_context(
                    std::move(opened).error(),
                    std::format("topic '{}' now has {} partitions in the "
                                "catalog, but partitions {} to {} could not be "
                                "opened; they are opened at the next restart",
                                name, info.partitions, served, info.partitions - 1));
            }
            auto grown = std::make_shared<PartitionSet>(*current.partitions);
            for (std::shared_ptr<PartitionWorker>& worker : *opened) {
                worker->start();
                grown->push_back(std::move(worker));
            }
            TopicView result;
            {
                const std::unique_lock lock(topics_mu_);
                current.runtime->info = std::make_shared<const catalog::TopicInfo>(info);
                current.runtime->partitions = std::move(grown);
                result = view_of(current.runtime);
            }
            // After publishing, so a member that rejoins at once is assigned
            // partitions that already take requests.
            coordinator_->on_topic_partitions_changed(name);
            return result;
        }));
    co_return describe(view);
}

asio::awaitable<Status> Broker::delete_topic(std::string name) {
    // The partition set read under admin_mu_ is complete: no growth can be
    // between its catalog entry and its runtime change.
    RIVET_ASSIGN_OR_CO_RETURN(const TopicView view,
                              co_await on_pool(pool_, [this, &name]() -> Result<TopicView> {
                                  const std::scoped_lock admin(admin_mu_);
                                  RIVET_ASSIGN_OR_RETURN(TopicView current, find_view(name));
                                  RIVET_TRY(catalog_->begin_delete_topic(name));
                                  // From here new operations see topic_deleted
                                  // (delivery.md section 14).
                                  current.runtime->deleting.store(true);
                                  return current;
                              }));
    coordinator_->on_topic_deleted(name);
    for (const auto& worker : *view.partitions) {
        co_await worker->close(ErrorCode::topic_deleted);
    }
    const Status finished = co_await on_pool(
        pool_, [this, id = view.info->id] { return catalog_->finish_delete_topic(id); });
    if (finished.ok()) {
        const std::unique_lock lock(topics_mu_);
        const auto it = topics_.find(name);
        if (it != topics_.end() && it->second == view.runtime) {
            topics_.erase(it);
        }
    }
    co_return finished;
}

Result<BackupCapture> Broker::capture_backup() {
    // The shared lock keeps the runtime map stable: a topic's runtime is
    // registered after the catalog journals it and removed only after its
    // deletion finishes, both under the exclusive lock.
    const std::shared_lock lock(topics_mu_);
    BackupCapture capture;
    RIVET_ASSIGN_OR_RETURN(capture.catalog, catalog_->capture_snapshot());
    std::map<std::uint64_t, std::shared_ptr<TopicRuntime>> by_id;
    for (const auto& [name, runtime] : topics_) {
        by_id.emplace(runtime->info->id, runtime);
    }
    for (const auto& [id, topic] : capture.catalog.state.topics) {
        if (topic.state != catalog::TopicState::active) {
            continue;  // the restored server finishes the deletion
        }
        const auto it = by_id.find(id);
        const PartitionSet* served = it == by_id.end() ? nullptr : it->second->partitions.get();
        for (std::uint32_t p = 0; p < topic.partitions; ++p) {
            BackupCapture::Partition part{.topic_id = id, .partition = p, .log = {}};
            if (served == nullptr || p >= served->size()) {
                // Journaled but not yet serving (a topic or added partitions
                // being opened): it holds no records, and the restored server
                // initialises it.
                capture.partitions.push_back(std::move(part));
                continue;
            }
            Result<storage::PinnedLog> pinned = (*served)[p]->log().pin_visible();
            if (!pinned.ok()) {
                return make_error(ErrorCode::partition_unavailable, "cannot back up {}/{}: {}",
                                  topic.name, p, pinned.error().message());
            }
            part.log = std::move(pinned).value();
            capture.partitions.push_back(std::move(part));
        }
    }
    return capture;
}

Result<TopicDescription> Broker::describe_topic(std::string_view name) const {
    RIVET_ASSIGN_OR_RETURN(const TopicView view, find_view(name));
    return describe(view);
}

std::vector<catalog::TopicInfo> Broker::list_topics(std::string_view prefix) const {
    std::vector<catalog::TopicInfo> out;
    const std::shared_lock lock(topics_mu_);
    for (const auto& [name, runtime] : topics_) {
        if (!runtime->deleting.load() && name.starts_with(prefix)) {
            out.push_back(*runtime->info);
        }
    }
    return out;
}

asio::awaitable<Result<AppendAck>> Broker::publish(std::string topic, std::uint32_t partition,
                                                   Bytes batch) {
    const auto received = std::chrono::steady_clock::now();
    RIVET_ASSIGN_OR_CO_RETURN(const TopicView view, find_view(topic));
    if (partition >= view.partitions->size()) {
        co_return make_error(ErrorCode::unknown_partition, "topic '{}' has {} partitions, not {}",
                             topic, view.partitions->size(), partition);
    }
    const record::BatchLimits limits = view.limits;
    // Reserve the append turn before the first suspension, so concurrent
    // publishes to one partition append in the order they arrived even though
    // validation runs on the pool. The guard releases the turn if this
    // publish never reaches the append.
    const std::shared_ptr<PartitionWorker>& worker = (*view.partitions)[partition];
    struct TurnGuard {
        PartitionWorker* worker;
        std::optional<std::uint64_t> turn;
        ~TurnGuard() {
            if (turn) {
                worker->release_append_turn(*turn);
            }
        }
    } guard{worker.get(), worker->reserve_append_turn()};
    // Checksum verification of a multi-megabyte batch is real CPU work; it
    // runs on the pool rather than the session's network thread.
    RIVET_ASSIGN_OR_CO_RETURN(
        const record::BatchHeader header, co_await on_pool(pool_, [&batch, &limits] {
            // protocol_error, not corrupt_data: the bytes came from a client,
            // and wire-protocol.md section 12.3 reports a batch that fails
            // validation as a protocol error on that request alone.
            return record::validate_batch(batch, limits, ErrorCode::protocol_error);
        }));
    const std::uint64_t turn = *guard.turn;
    guard.turn.reset();
    Result<AppendAck> ack = co_await worker->submit_append(turn, std::move(batch), header);
    if (ack.ok()) {
        // Validation, the append turn, the group commit and, for fsync
        // topics, the fdatasync: what the client waits for, less the network.
        const double seconds =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - received).count();
        (ack->level == AckLevel::durable ? ack_seconds_durable_ : ack_seconds_written_)
            .observe(seconds);
    }
    co_return ack;
}

asio::awaitable<Result<FetchResult>> Broker::fetch(std::string topic, std::uint32_t partition,
                                                   std::uint64_t offset, std::uint32_t max_bytes,
                                                   std::chrono::milliseconds max_wait,
                                                   std::uint32_t max_response_bytes) {
    RIVET_ASSIGN_OR_CO_RETURN(const std::shared_ptr<PartitionWorker> worker,
                              find_partition(topic, partition));
    // Cancellation is reported as a result, never thrown: an exception
    // would skip the waiter clean-up below.
    co_await asio::this_coro::throw_if_cancelled(false);
    max_wait = std::clamp(max_wait, std::chrono::milliseconds::zero(), config_.max_fetch_wait);
    const MonoTime deadline = SteadyClock::now() + max_wait;
    const auto executor = co_await asio::this_coro::executor;

    for (;;) {
        Result<storage::FetchResult> read = co_await on_pool(
            pool_, [&worker, offset, max_bytes] { return worker->log().read(offset, max_bytes); });
        if (!read.ok()) {
            co_return std::move(read).error();
        }
        const bool expired = SteadyClock::now() >= deadline;
        if (!read->data.empty() || expired) {
            if (read->data.size() > max_response_bytes) {
                co_return make_error(ErrorCode::record_too_large,
                                     "the batch at offset {} is {} bytes, above the {} bytes the "
                                     "client accepts; raise the client's receive limit",
                                     offset, read->data.size(), max_response_bytes);
            }
            co_return FetchResult{.batches = std::move(read->data),
                                  .log_start_offset = read->offsets.log_start_offset,
                                  .high_watermark = read->offsets.high_watermark};
        }

        // Long poll: wait for the HWM to pass `offset` or for the deadline.
        // An offset in a repair gap that ends at the HWM reads as empty with
        // next_offset at the gap's end; wait from there, or this loop would
        // spin until the deadline.
        const std::uint64_t wait_from = std::max(offset, read->next_offset);
        // The registration is removed on every path, including destruction
        // of this coroutine, because the notifier would otherwise keep a
        // timer bound to the caller's executor alive.
        auto timer = std::make_shared<asio::steady_timer>(executor, deadline);
        struct Registration {
            DataNotifier* notifier;
            DataNotifier::Registration entry;
            ~Registration() { notifier->remove(entry); }
        } const registration{&worker->notifier(), worker->notifier().add(wait_from, timer)};
        // A cancellation that arrived while the read ran on the pool was not
        // delivered to any operation, but the state records it.
        if ((co_await asio::this_coro::cancellation_state).cancelled()
            != asio::cancellation_type::none) {
            co_return make_error(ErrorCode::cancelled, "fetch cancelled");
        }
        // Re-check after registering so a notification that raced with the
        // registration cannot be missed.
        if (worker->log().offsets().high_watermark <= wait_from
            && worker->log().state() == storage::PartitionState::healthy) {
            asio::error_code ec;
            co_await timer->async_wait(asio::redirect_error(asio::use_awaitable, ec));
        }
        if ((co_await asio::this_coro::cancellation_state).cancelled()
            != asio::cancellation_type::none) {
            co_return make_error(ErrorCode::cancelled, "fetch cancelled");
        }
        if (Result<TopicView> still = find_view(topic); !still.ok()) {
            co_return std::move(still).error();
        }
    }
}

asio::awaitable<Result<ListOffsetsResult>> Broker::list_offsets(std::string topic,
                                                                std::uint32_t partition,
                                                                OffsetQuery query,
                                                                std::int64_t timestamp_ms) {
    RIVET_ASSIGN_OR_CO_RETURN(const std::shared_ptr<PartitionWorker> worker,
                              find_partition(topic, partition));
    const storage::PartitionLog& log = worker->log();
    if (log.state() == storage::PartitionState::failed) {
        co_return make_error(ErrorCode::partition_unavailable, "partition failed: {}",
                             log.failure_reason());
    }
    const storage::PartitionOffsets offsets = log.offsets();
    ListOffsetsResult out{.log_start_offset = offsets.log_start_offset,
                          .high_watermark = offsets.high_watermark};
    switch (query) {
        case OffsetQuery::earliest:
            out.offset = offsets.log_start_offset;
            break;
        case OffsetQuery::latest:
            out.offset = offsets.high_watermark;
            break;
        case OffsetQuery::timestamp: {
            RIVET_ASSIGN_OR_CO_RETURN(out.offset, co_await on_pool(pool_, [&log, timestamp_ms] {
                                          return log.offset_for_timestamp(timestamp_ms);
                                      }));
            break;
        }
    }
    co_return out;
}

Result<consumer::JoinResult> Broker::join_group(std::string_view group, std::string_view member_id,
                                                const std::vector<std::string>& topics,
                                                std::chrono::milliseconds session_timeout) {
    RIVET_TRY(catalog::validate_group_name(group));
    return coordinator_->join(group, member_id, topics, session_timeout);
}

Status Broker::heartbeat(std::string_view group, std::string_view member_id,
                         std::uint64_t generation) {
    return coordinator_->heartbeat(group, member_id, generation);
}

Status Broker::leave_group(std::string_view group, std::string_view member_id) {
    return coordinator_->leave(group, member_id);
}

asio::awaitable<Status> Broker::commit_offsets(std::string group, std::string member_id,
                                               std::uint64_t generation,
                                               std::vector<CommitEntry> entries) {
    RIVET_CO_TRY(catalog::validate_group_name(group));
    if (entries.empty() || entries.size() > kMaxCommitEntries) {
        co_return make_error(ErrorCode::invalid_argument,
                             "a commit must name between 1 and {} partitions", kMaxCommitEntries);
    }
    std::vector<consumer::PartitionRef> refs;
    std::vector<catalog::OffsetCommit> commits;
    refs.reserve(entries.size());
    commits.reserve(entries.size());
    for (CommitEntry& e : entries) {
        RIVET_ASSIGN_OR_CO_RETURN(const std::shared_ptr<PartitionWorker> worker,
                                  find_partition(e.topic, e.partition));
        RIVET_ASSIGN_OR_CO_RETURN(const TopicView view, find_view(e.topic));
        // Check 5 of consumer-groups.md section 4. The HWM never decreases, so
        // checking it before the durable write is sufficient.
        const std::uint64_t hwm = worker->log().offsets().high_watermark;
        if (e.offset > hwm) {
            co_return make_error(ErrorCode::offset_out_of_range,
                                 "cannot commit offset {} for {}/{}: high watermark is {}",
                                 e.offset, e.topic, e.partition, hwm);
        }
        refs.push_back(consumer::PartitionRef{e.topic, e.partition});
        commits.push_back(catalog::OffsetCommit{.topic_id = view.info->id,
                                                .partition = e.partition,
                                                .offset = e.offset,
                                                .generation = generation,
                                                .metadata = std::move(e.metadata)});
    }
    // The coordinator holds the group's lock across the durable write, so
    // that blocking step belongs on the pool.
    co_return co_await on_pool(pool_, [this, &group, &member_id, generation, &refs, &commits] {
        return coordinator_->commit(group, member_id, generation, refs, [this, &group, &commits] {
            return catalog_->commit_offsets(group, commits);
        });
    });
}

Result<std::vector<CommittedEntry>> Broker::fetch_committed_offsets(
    std::string_view group,
    const std::vector<std::pair<std::string, std::uint32_t>>& partitions) const {
    RIVET_TRY(catalog::validate_group_name(group));
    std::vector<CommittedEntry> out;
    if (partitions.empty()) {
        for (const auto& [key, position] : catalog_->committed_positions(group)) {
            const auto topic = catalog_->find_topic(key.topic_id);
            if (!topic || topic->state != catalog::TopicState::active) {
                continue;
            }
            out.push_back(CommittedEntry{.topic = topic->name,
                                         .partition = key.partition,
                                         .offset = position.offset,
                                         .metadata = position.metadata});
        }
        return out;
    }
    for (const auto& [topic, partition] : partitions) {
        RIVET_ASSIGN_OR_RETURN(const TopicView view, find_view(topic));
        if (partition >= view.partitions->size()) {
            return make_error(ErrorCode::unknown_partition, "topic '{}' has no partition {}", topic,
                              partition);
        }
        CommittedEntry entry{.topic = topic, .partition = partition};
        if (const auto position = catalog_->committed_position(group, view.info->id, partition)) {
            entry.offset = position->offset;
            entry.metadata = position->metadata;
        }
        out.push_back(std::move(entry));
    }
    return out;
}

std::optional<consumer::GroupDescription> Broker::describe_group(std::string_view group) const {
    return coordinator_->describe(group);
}

void Broker::collect_metrics(obs::MetricsWriter& out) const {
    struct TopicTotals {
        double size = 0, failed = 0, pending_appends = 0, pending_bytes = 0, parked = 0,
               acks_durable = 0, acks_written = 0, append_errors = 0, syncs = 0, sync_failures = 0,
               retention_segments = 0, retention_bytes = 0, checkpoints = 0,
               checkpoint_failures = 0;
    };
    std::map<std::string, TopicTotals> totals;
    std::map<std::uint64_t, std::pair<std::string, std::vector<std::uint64_t>>> hwms;
    {
        const std::shared_lock lock(topics_mu_);
        for (const auto& [name, runtime] : topics_) {
            if (runtime->deleting.load()) {
                continue;
            }
            TopicTotals& t = totals[name];
            auto& [topic_name, partition_hwms] = hwms[runtime->info->id];
            topic_name = name;
            for (const auto& worker : *runtime->partitions) {
                const storage::PartitionLog& log = worker->log();
                const PartitionCounters& c = worker->counters();
                const auto relaxed = [](const std::atomic<std::uint64_t>& a) {
                    return static_cast<double>(a.load(std::memory_order_relaxed));
                };
                t.size += static_cast<double>(log.size_bytes());
                t.failed += log.state() == storage::PartitionState::failed ? 1 : 0;
                t.pending_appends += static_cast<double>(worker->pending_appends());
                t.pending_bytes += static_cast<double>(worker->pending_bytes());
                t.parked += static_cast<double>(worker->notifier().waiting());
                t.acks_durable += relaxed(c.acks_durable);
                t.acks_written += relaxed(c.acks_written);
                t.append_errors += relaxed(c.append_errors);
                t.syncs += relaxed(c.syncs);
                t.sync_failures += relaxed(c.sync_failures);
                t.retention_segments += relaxed(c.retention_segments_removed);
                t.retention_bytes += relaxed(c.retention_bytes_removed);
                t.checkpoints += relaxed(c.checkpoints_written);
                t.checkpoint_failures += relaxed(c.checkpoint_failures);
                partition_hwms.push_back(log.offsets().high_watermark);
            }
        }
    }
    // One family at a time, as the exposition format requires.
    const auto each = [&](std::string_view metric, std::string_view help, bool counter,
                          double TopicTotals::*field) {
        for (const auto& [name, t] : totals) {
            const obs::Labels labels{{"topic", name}};
            if (counter) {
                out.counter(metric, help, labels, t.*field);
            } else {
                out.gauge(metric, help, labels, t.*field);
            }
        }
    };
    each("rivet_topic_size_bytes", "Bytes stored for the topic across partitions", false,
         &TopicTotals::size);
    each("rivet_topic_failed_partitions", "Partitions of the topic in the failed state", false,
         &TopicTotals::failed);
    each("rivet_topic_pending_appends", "Appends admitted but not yet acknowledged", false,
         &TopicTotals::pending_appends);
    each("rivet_topic_pending_append_bytes", "Batch bytes admitted but not yet acknowledged", false,
         &TopicTotals::pending_bytes);
    each("rivet_topic_parked_fetches", "Long-poll fetches waiting for data", false,
         &TopicTotals::parked);
    each("rivet_publish_acks_durable_total", "Batches acknowledged after fdatasync", true,
         &TopicTotals::acks_durable);
    each("rivet_publish_acks_written_total", "Batches acknowledged after write (os-buffered)", true,
         &TopicTotals::acks_written);
    each("rivet_append_errors_total", "Appends that failed before acknowledgement", true,
         &TopicTotals::append_errors);
    each("rivet_storage_syncs_total", "fdatasync calls issued for appends", true,
         &TopicTotals::syncs);
    each("rivet_storage_sync_failures_total", "fdatasync calls that failed", true,
         &TopicTotals::sync_failures);
    each("rivet_retention_segments_removed_total", "Segments removed by retention", true,
         &TopicTotals::retention_segments);
    each("rivet_retention_bytes_removed_total", "Bytes removed by retention", true,
         &TopicTotals::retention_bytes);
    each("rivet_storage_recovery_checkpoints_total",
         "Recovery checkpoints written for active segments", true, &TopicTotals::checkpoints);
    each("rivet_storage_recovery_checkpoint_failures_total",
         "Recovery checkpoints that could not be written (startup then scans in full)", true,
         &TopicTotals::checkpoint_failures);

    // Consumer lag: per (group, topic), the sum over committed partitions of
    // high watermark minus committed position.
    std::map<std::pair<std::string, std::string>, double> lag;
    const catalog::CatalogState catalog_state = catalog_->state_copy();
    for (const auto& [key, position] : catalog_state.positions) {
        const auto topic = hwms.find(key.topic_id);
        if (topic == hwms.end() || key.partition >= topic->second.second.size()) {
            continue;
        }
        const std::uint64_t hwm = topic->second.second[key.partition];
        const auto entry = std::pair{key.group, topic->second.first};
        if (!lag.contains(entry) && lag.size() >= kMaxLagSeries) {
            continue;
        }
        lag[entry] += hwm > position.offset ? static_cast<double>(hwm - position.offset) : 0.0;
    }
    for (const auto& [entry, value] : lag) {
        out.gauge("rivet_consumer_group_lag_records",
                  "Records between committed positions and the high watermark",
                  {{"group", entry.first}, {"topic", entry.second}}, value);
    }
    const HealthReport h = health();
    out.gauge("rivet_ready", "1 if the server is ready to serve", {}, h.ready ? 1 : 0);
    out.gauge("rivet_group_members", "Live consumer-group members", {},
              static_cast<double>(h.group_members));
    out.gauge("rivet_catalog_failed", "1 if the metadata catalog is unavailable", {},
              catalog_->failed() ? 1 : 0);
    out.gauge("rivet_incarnation", "Server incarnation number", {},
              static_cast<double>(h.incarnation));

    out.histogram("rivet_storage_sync_seconds",
                  "Duration of fdatasync calls that had appended data to make durable", {},
                  sync_seconds_);
    out.histogram("rivet_publish_ack_seconds",
                  "Time from a publish reaching the broker to its acknowledgement, by level",
                  {{"level", "durable"}}, ack_seconds_durable_);
    out.histogram("rivet_publish_ack_seconds",
                  "Time from a publish reaching the broker to its acknowledgement, by level",
                  {{"level", "written"}}, ack_seconds_written_);
}

ProducerIdentity Broker::init_producer() {
    // The incarnation in the high half keeps ids unique across restarts
    // without persisting a counter; a restarted producer gets a new id and
    // starts at sequence 0.
    const std::uint64_t counter = next_producer_.fetch_add(1) + 1;
    return ProducerIdentity{.producer_id = (incarnation() << 32U) | (counter & 0xFFFFFFFFULL),
                            .producer_epoch = 0};
}

std::uint64_t Broker::incarnation() const {
    return catalog_->incarnation();
}

HealthReport Broker::health() const {
    HealthReport report;
    report.incarnation = catalog_->incarnation();
    report.group_members = coordinator_->member_count();
    if (stopping_.load()) {
        report.not_ready_reasons.emplace_back("server is shutting down");
    }
    if (catalog_->failed()) {
        report.not_ready_reasons.push_back("catalog unavailable: " + catalog_->failure_reason());
    }
    const std::shared_lock lock(topics_mu_);
    for (const auto& [name, runtime] : topics_) {
        if (runtime->deleting.load()) {
            continue;
        }
        ++report.topics;
        const PartitionSet& partitions = *runtime->partitions;
        for (std::uint32_t p = 0; p < partitions.size(); ++p) {
            ++report.partitions;
            const storage::PartitionLog& log = partitions[p]->log();
            if (log.state() == storage::PartitionState::failed) {
                ++report.failed_partitions;
                report.not_ready_reasons.push_back(
                    std::format("partition {}/{} failed: {}", name, p, log.failure_reason()));
            }
        }
    }
    report.ready = report.not_ready_reasons.empty();
    return report;
}

}  // namespace rivet::broker
