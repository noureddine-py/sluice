#include "catalog/catalog.hpp"

#include <charconv>
#include <format>

#include "base/assert.hpp"
#include "base/try.hpp"
#include "record/batch_builder.hpp"

namespace rivet::catalog {
namespace {

namespace fs = std::filesystem;

// Metadata entries may be large (a commit of many partitions), so they use
// limits well above the topic defaults; the format caps still apply.
record::BatchLimits metadata_limits() {
    record::BatchLimits l;
    l.max_batch_bytes = record::BatchLimits::kMaxBatchBytesCap;
    l.max_value_bytes = record::BatchLimits::kMaxValueBytesCap;
    l.max_records = 1;
    return l;
}

constexpr std::uint64_t kMaxSnapshotBytes = 1ULL << 30U;
constexpr std::size_t kMaxCommitsPerRequest = 10'000;

std::optional<std::uint64_t> parse_topic_id(std::string_view name) {
    std::uint64_t id = 0;
    const auto [ptr, ec] = std::from_chars(name.data(), name.data() + name.size(), id);
    if (ec != std::errc() || ptr != name.data() + name.size() || name.empty()
        || (name.size() > 1 && name.front() == '0')) {
        return std::nullopt;
    }
    return id;
}

Error unavailable(std::string_view reason) {
    return make_error(ErrorCode::unavailable, "catalog is unavailable: {}", reason);
}

}  // namespace

Catalog::Catalog(Passkey, DataDirectory& dir, const Clock& clock, const CatalogOptions& options)
    : dir_(&dir), fs_(&dir.file_system()), clock_(&clock), options_(options) {}

Result<std::unique_ptr<Catalog>> Catalog::open(DataDirectory& dir, const Clock& clock,
                                               const CatalogOptions& options,
                                               CatalogRecovery& recovery) {
    auto catalog = std::make_unique<Catalog>(Passkey{}, dir, clock, options);
    RIVET_TRY(catalog->recover(recovery));
    return catalog;
}

Status Catalog::recover(CatalogRecovery& recovery) {
    const std::scoped_lock write(write_mu_);

    std::uint64_t applied = 0;
    RIVET_ASSIGN_OR_RETURN(const bool has_snapshot, fs_->exists(dir_->snapshot_path()));
    if (has_snapshot) {
        RIVET_ASSIGN_OR_RETURN(const Bytes raw,
                               io::read_file(*fs_, dir_->snapshot_path(), kMaxSnapshotBytes));
        Result<Snapshot> snap = decode_snapshot(raw);
        if (!snap.ok()) {
            return with_context(std::move(snap).error(), "catalog snapshot cannot be used");
        }
        state_ = std::move(snap->state);
        applied = snap->applied_offset;
        recovery.snapshot_loaded = true;
        recovery.snapshot_offset = applied;
    }

    storage::PartitionConfig log_config;
    log_config.segment_bytes = options_.metadata_segment_bytes;
    log_config.durability = storage::Durability::fsync;
    RIVET_ASSIGN_OR_RETURN(log_, storage::PartitionLog::open(*fs_, dir_->metadata_log_dir(),
                                                             log_config, *clock_, recovery.log));
    if (log_->state() == storage::PartitionState::failed) {
        return make_error(ErrorCode::corrupt_data, "metadata log is damaged: {}",
                          log_->failure_reason());
    }
    const storage::PartitionOffsets offsets = log_->offsets();
    if (offsets.log_start_offset > applied) {
        return make_error(ErrorCode::corrupt_data,
                          "metadata log starts at {} but the snapshot covers only up to {}",
                          offsets.log_start_offset, applied);
    }
    if (applied > offsets.high_watermark) {
        return make_error(ErrorCode::corrupt_data,
                          "snapshot covers offset {} beyond the metadata log end {}", applied,
                          offsets.high_watermark);
    }

    // Replay everything the snapshot does not reflect.
    std::uint64_t next = applied;
    while (next < offsets.high_watermark) {
        RIVET_ASSIGN_OR_RETURN(const storage::FetchResult chunk, log_->read(next, 4U << 20U));
        std::size_t pos = 0;
        while (pos < chunk.data.size()) {
            const ByteSpan rest = ByteSpan(chunk.data).subspan(pos);
            RIVET_ASSIGN_OR_RETURN(
                const record::BatchHeader header,
                record::decode_batch_header(rest, record::BatchLimits::kMaxBatchBytesCap,
                                            ErrorCode::corrupt_data));
            record::RecordIterator records(rest, header);
            for (;;) {
                RIVET_ASSIGN_OR_RETURN(auto rec, records.next());
                if (!rec) {
                    break;
                }
                if (rec->offset < next) {
                    continue;
                }
                RIVET_ASSIGN_OR_RETURN(const MetadataEntry entry, decode_entry(rec->value));
                if (Status applied_ok = apply_entry(state_, entry); !applied_ok.ok()) {
                    return with_context(std::move(applied_ok).error(),
                                        std::format("metadata log offset {}", rec->offset));
                }
                ++recovery.entries_replayed;
                next = rec->offset + 1;
            }
            pos += header.batch_length;
        }
        next = std::max(next, chunk.next_offset);
    }
    bytes_since_snapshot_ = log_->size_bytes();

    RIVET_TRY(journal(ServerStarted{state_.incarnation + 1}));
    recovery.incarnation = state_.incarnation;

    // Resume deletions interrupted by a crash, then clear the trash and any
    // directory the catalog does not know.
    std::vector<std::uint64_t> deleting;
    for (const auto& [id, topic] : state_.topics) {
        if (topic.state == TopicState::deleting) {
            deleting.push_back(id);
        }
    }
    for (const std::uint64_t id : deleting) {
        RIVET_TRY(finish_delete_locked(id));
        recovery.notes.push_back(std::format("resumed deletion of topic id {}", id));
    }
    return cleanup_topic_directories(recovery);
}

Status Catalog::cleanup_topic_directories(CatalogRecovery& recovery) {
    RIVET_ASSIGN_OR_RETURN(const auto trash, fs_->list_directory(dir_->trash_dir()));
    for (const std::string& name : trash) {
        RIVET_TRY(fs_->remove_tree(dir_->trash_dir() / name));
        recovery.notes.push_back("emptied trash entry " + name);
    }
    RIVET_ASSIGN_OR_RETURN(const auto topics, fs_->list_directory(dir_->topics_dir()));
    bool removed = false;
    for (const std::string& name : topics) {
        const auto id = parse_topic_id(name);
        if (id && state_.topics.contains(*id)) {
            continue;
        }
        // Left by a creation that crashed before it was journaled, or not
        // ours at all; either way no catalog entry refers to it.
        RIVET_TRY(fs_->rename(dir_->topics_dir() / name, dir_->trash_dir() / name));
        RIVET_TRY(fs_->remove_tree(dir_->trash_dir() / name));
        removed = true;
        recovery.notes.push_back("removed orphaned topic directory " + name);
    }
    for (const auto& [id, topic] : state_.topics) {
        if (topic.state != TopicState::active) {
            continue;
        }
        Result<std::vector<std::string>> entries = fs_->list_directory(dir_->topic_dir(id));
        if (!entries.ok()) {
            if (entries.code() == ErrorCode::not_found) {
                continue;  // the partitions report it when they open
            }
            return std::move(entries).error();
        }
        bool removed_partition = false;
        for (const std::string& entry : *entries) {
            const std::optional<std::uint64_t> index = parse_topic_id(entry);
            if (!index || *index < topic.partitions) {
                continue;
            }
            // Left by an addition of partitions that crashed before it was
            // journaled; it was created empty and nothing has written to it.
            const std::string parked = std::format("{}.{}", id, entry);
            RIVET_TRY(fs_->rename(dir_->topic_dir(id) / entry, dir_->trash_dir() / parked));
            RIVET_TRY(fs_->remove_tree(dir_->trash_dir() / parked));
            removed_partition = true;
            recovery.notes.push_back(
                std::format("removed orphaned partition directory {}/{}", id, entry));
        }
        if (removed_partition) {
            RIVET_TRY(fs_->sync_directory(dir_->topic_dir(id)));
            removed = true;
        }
    }
    if (removed || !trash.empty()) {
        RIVET_TRY(fs_->sync_directory(dir_->topics_dir()));
        RIVET_TRY(fs_->sync_directory(dir_->trash_dir()));
    }
    return {};
}

Status Catalog::check_writable() const {
    if (failed_.load()) {
        const std::shared_lock lock(state_mu_);
        return unavailable(failure_reason_);
    }
    return {};
}

Error Catalog::fail_catalog(const Error& error) {
    failed_.store(true);
    const std::unique_lock lock(state_mu_);
    failure_reason_ = error.to_string();
    return unavailable(failure_reason_);
}

Result<std::size_t> Catalog::append_entry(const MetadataEntry& entry) {
    const Bytes value = encode_entry(entry);
    record::BatchBuilder builder(metadata_limits());
    RIVET_TRY(builder.add({.value = value, .timestamp_ms = clock_->wall_time_ms()}));
    Bytes batch = builder.finish();
    const record::BatchHeader header =
        record::decode_batch_header(batch, record::BatchLimits::kMaxBatchBytesCap,
                                    ErrorCode::internal)
            .value();
    if (auto appended = log_->append(batch, header); !appended.ok()) {
        if (appended.code() == ErrorCode::no_space || appended.code() == ErrorCode::io_error) {
            // The log undid the partial write; nothing was journaled.
            return std::move(appended).error();
        }
        return fail_catalog(appended.error());
    }
    return batch.size();
}

void Catalog::after_apply(std::size_t journaled_bytes) {
    bytes_since_snapshot_ += journaled_bytes;
    if (bytes_since_snapshot_ >= options_.snapshot_after_bytes) {
        // The entries are already durable; a snapshot failure only delays
        // compaction and is kept for diagnostics.
        if (Status snap = snapshot_locked(); !snap.ok()) {
            last_snapshot_error_ = snap.error().to_string();
        }
    }
}

Status Catalog::journal(const MetadataEntry& entry) {
    RIVET_TRY(check_writable());
    {
        const std::shared_lock lock(state_mu_);
        RIVET_TRY(check_entry(state_, entry));
    }
    RIVET_ASSIGN_OR_RETURN(const std::size_t bytes, append_entry(entry));
    if (Status synced = log_->sync(); !synced.ok()) {
        return fail_catalog(synced.error());
    }
    {
        const std::unique_lock lock(state_mu_);
        apply_checked_entry(state_, entry);
    }
    after_apply(bytes);
    return {};
}

Catalog::ExclusiveSection::ExclusiveSection(Catalog& catalog)
    : catalog_(&catalog), lock_(catalog.write_mu_) {
    ++catalog_->exclusive_waiting_;
    catalog_->pipeline_cv_.wait(
        lock_, [this] { return !catalog_->leader_active_ && catalog_->commit_queue_.empty(); });
}

Catalog::ExclusiveSection::~ExclusiveSection() {
    --catalog_->exclusive_waiting_;
    lock_.unlock();
    catalog_->pipeline_cv_.notify_all();
}

void Catalog::lead(std::unique_lock<std::mutex>& lock) {
    leader_active_ = true;
    while (!commit_queue_.empty()) {
        std::vector<PendingCommit*> batch(commit_queue_.begin(), commit_queue_.end());
        commit_queue_.clear();
        lock.unlock();

        // Only the leader touches the log while leader_active_ is set, so
        // the log's single-writer rule holds with write_mu_ released.
        std::vector<std::size_t> appended(batch.size(), 0);
        bool any = false;
        for (std::size_t i = 0; i < batch.size(); ++i) {
            if (failed_.load()) {
                batch[i]->result = unavailable(failure_reason());
                continue;
            }
            Result<std::size_t> bytes = append_entry(batch[i]->entry);
            if (bytes.ok()) {
                appended[i] = *bytes;
                any = true;
            } else {
                batch[i]->result = std::move(bytes).error();
            }
        }
        Status synced;
        if (any && !failed_.load()) {
            synced = log_->sync();
            if (!synced.ok()) {
                synced = fail_catalog(synced.error());
            }
        }

        lock.lock();
        std::size_t journaled = 0;
        {
            const std::unique_lock state_lock(state_mu_);
            for (std::size_t i = 0; i < batch.size(); ++i) {
                if (appended[i] == 0) {
                    continue;
                }
                if (!synced.ok() || failed_.load()) {
                    batch[i]->result = synced.ok() ? Status(unavailable(failure_reason_)) : synced;
                    continue;
                }
                apply_checked_entry(state_, batch[i]->entry);
                journaled += appended[i];
            }
        }
        if (journaled > 0) {
            after_apply(journaled);
        }
        for (PendingCommit* p : batch) {
            p->done = true;
        }
        pipeline_cv_.notify_all();
    }
    leader_active_ = false;
    pipeline_cv_.notify_all();
}

Status Catalog::snapshot() {
    const ExclusiveSection exclusive(*this);
    RIVET_TRY(check_writable());
    return snapshot_locked();
}

Status Catalog::snapshot_locked() {
    Snapshot snap;
    {
        const std::shared_lock lock(state_mu_);
        snap.state = state_;
    }
    snap.applied_offset = log_->offsets().high_watermark;
    RIVET_TRY(io::write_file_atomically(*fs_, dir_->snapshot_path(), encode_snapshot(snap)));
    // Only once the snapshot is durable may the entries it covers go away.
    RIVET_ASSIGN_OR_RETURN(const storage::RetentionResult removed,
                           log_->apply_retention(storage::RetentionPolicy{
                               .remove_before_offset = snap.applied_offset}));
    if (!removed.errors.empty()) {
        last_snapshot_error_ = removed.errors.front();
    }
    bytes_since_snapshot_ = 0;
    return {};
}

Result<Snapshot> Catalog::capture_snapshot() {
    // Idle pipeline: every entry below the high watermark is applied to
    // state_, and none is half-applied.
    const ExclusiveSection exclusive(*this);
    RIVET_TRY(check_writable());
    Snapshot snap;
    {
        const std::shared_lock lock(state_mu_);
        snap.state = state_;
    }
    snap.applied_offset = log_->offsets().high_watermark;
    return snap;
}

std::uint64_t Catalog::incarnation() const {
    const std::shared_lock lock(state_mu_);
    return state_.incarnation;
}

Result<TopicInfo> Catalog::create_topic(std::string_view name, std::uint32_t partitions,
                                        const TopicConfig& config) {
    RIVET_TRY(validate_topic_name(name));
    if (partitions == 0 || partitions > kMaxPartitionsPerTopic) {
        return make_error(ErrorCode::invalid_argument, "partition count must be in [1, {}]",
                          kMaxPartitionsPerTopic);
    }
    RIVET_TRY(config.validate());

    const ExclusiveSection exclusive(*this);
    RIVET_TRY(check_writable());
    TopicInfo topic;
    {
        const std::shared_lock lock(state_mu_);
        if (const TopicInfo* existing = state_.find_topic(name)) {
            if (existing->state == TopicState::deleting) {
                return make_error(ErrorCode::topic_being_deleted,
                                  "topic '{}' is being deleted; retry when deletion completes",
                                  name);
            }
            return make_error(ErrorCode::already_exists, "topic '{}' already exists", name);
        }
        topic.id = state_.next_topic_id;
    }
    topic.name = std::string(name);
    topic.partitions = partitions;
    topic.config = config;
    topic.created_ms = clock_->wall_time_ms();

    // Directories first: if we crash before the journal entry, startup removes
    // them as orphans; if we crash after, the topic exists and its partitions
    // initialise themselves on first open.
    const fs::path topic_dir = dir_->topic_dir(topic.id);
    RIVET_TRY(fs_->create_directory(topic_dir));
    for (std::uint32_t p = 0; p < partitions; ++p) {
        RIVET_TRY(fs_->create_directory(dir_->partition_dir(topic.id, p)));
    }
    RIVET_TRY(fs_->sync_directory(topic_dir));
    RIVET_TRY(fs_->sync_directory(dir_->topics_dir()));

    RIVET_TRY(journal(TopicCreated{topic}));
    return topic;
}

Result<TopicInfo> Catalog::update_topic_config(std::string_view name, const TopicConfig& config) {
    RIVET_TRY(config.validate());
    const ExclusiveSection exclusive(*this);
    std::optional<TopicInfo> topic = find_topic(name);
    if (!topic) {
        return make_error(ErrorCode::unknown_topic, "topic '{}' does not exist", name);
    }
    if (config.segment_bytes != topic->config.segment_bytes
        || config.durability != topic->config.durability) {
        // Changing these under a running partition would invalidate the
        // acknowledgement level already reported to producers.
        return make_error(ErrorCode::invalid_argument,
                          "durability and segment_bytes cannot be changed after creation");
    }
    RIVET_TRY(journal(TopicConfigUpdated{topic->id, config}));
    topic->config = config;
    return *topic;
}

Result<TopicInfo> Catalog::add_partitions(std::string_view name, std::uint32_t partitions) {
    if (partitions == 0 || partitions > kMaxPartitionsPerTopic) {
        return make_error(ErrorCode::invalid_argument, "a topic has 1 to {} partitions, not {}",
                          kMaxPartitionsPerTopic, partitions);
    }
    const ExclusiveSection exclusive(*this);
    std::optional<TopicInfo> topic = find_topic(name);
    if (!topic) {
        return make_error(ErrorCode::unknown_topic, "topic '{}' does not exist", name);
    }
    if (partitions <= topic->partitions) {
        // Removing partitions would discard their records and move keys;
        // asking for the current count is a mistake worth reporting too.
        return make_error(ErrorCode::invalid_argument,
                          "topic '{}' has {} partitions; partitions can only be added", name,
                          topic->partitions);
    }
    // Directories first, as for create_topic: a crash before the journal
    // entry leaves empty directories beyond the topic's count, which startup
    // removes (and a retry would reuse); after it, they exist.
    for (std::uint32_t p = topic->partitions; p < partitions; ++p) {
        RIVET_TRY(fs_->create_directory(dir_->partition_dir(topic->id, p)));
    }
    RIVET_TRY(fs_->sync_directory(dir_->topic_dir(topic->id)));
    RIVET_TRY(journal(TopicPartitionsAdded{.topic_id = topic->id, .partitions = partitions}));
    topic->partitions = partitions;
    return *topic;
}

Result<TopicInfo> Catalog::begin_delete_topic(std::string_view name) {
    const ExclusiveSection exclusive(*this);
    TopicInfo topic;
    {
        const std::shared_lock lock(state_mu_);
        const TopicInfo* existing = state_.find_topic(name);
        if (existing == nullptr) {
            return make_error(ErrorCode::unknown_topic, "topic '{}' does not exist", name);
        }
        if (existing->state == TopicState::deleting) {
            return make_error(ErrorCode::topic_being_deleted, "topic '{}' is already being deleted",
                              name);
        }
        topic = *existing;
    }
    RIVET_TRY(journal(TopicDeleting{topic.id}));
    topic.state = TopicState::deleting;
    return topic;
}

Status Catalog::finish_delete_topic(std::uint64_t topic_id) {
    const ExclusiveSection exclusive(*this);
    return finish_delete_locked(topic_id);
}

Status Catalog::remove_topic_files(std::uint64_t topic_id) {
    const fs::path live = dir_->topic_dir(topic_id);
    const fs::path trash = dir_->trash_dir() / std::to_string(topic_id);
    RIVET_TRY(fs_->remove_tree(trash));
    RIVET_ASSIGN_OR_RETURN(const bool exists, fs_->exists(live));
    if (exists) {
        // The rename makes the removal atomic from the catalog's point of view:
        // after a crash the directory is either live (and the topic still
        // deleting) or in the trash, which startup empties.
        RIVET_TRY(fs_->rename(live, trash));
        RIVET_TRY(fs_->sync_directory(dir_->topics_dir()));
        RIVET_TRY(fs_->sync_directory(dir_->trash_dir()));
        RIVET_TRY(fs_->remove_tree(trash));
    }
    return {};
}

Status Catalog::finish_delete_locked(std::uint64_t topic_id) {
    RIVET_TRY(check_writable());
    {
        const std::shared_lock lock(state_mu_);
        const TopicInfo* topic = state_.find_topic(topic_id);
        if (topic == nullptr || topic->state != TopicState::deleting) {
            return make_error(ErrorCode::invalid_argument, "topic id {} is not being deleted",
                              topic_id);
        }
    }
    RIVET_TRY(remove_topic_files(topic_id));
    return journal(TopicDeleted{topic_id});
}

std::optional<TopicInfo> Catalog::find_topic(std::string_view name) const {
    const std::shared_lock lock(state_mu_);
    const TopicInfo* topic = state_.find_topic(name);
    if (topic == nullptr || topic->state != TopicState::active) {
        return std::nullopt;
    }
    return *topic;
}

std::optional<TopicInfo> Catalog::find_topic(std::uint64_t topic_id) const {
    const std::shared_lock lock(state_mu_);
    const TopicInfo* topic = state_.find_topic(topic_id);
    return topic == nullptr ? std::nullopt : std::optional<TopicInfo>(*topic);
}

std::vector<TopicInfo> Catalog::list_topics() const {
    const std::shared_lock lock(state_mu_);
    std::vector<TopicInfo> out;
    out.reserve(state_.topics.size());
    for (const auto& [id, topic] : state_.topics) {
        out.push_back(topic);
    }
    return out;
}

Status Catalog::commit_offsets(std::string_view group, std::span<const OffsetCommit> commits) {
    RIVET_TRY(validate_group_name(group));
    if (commits.empty() || commits.size() > kMaxCommitsPerRequest) {
        return make_error(ErrorCode::invalid_argument,
                          "a commit must name between 1 and {} partitions", kMaxCommitsPerRequest);
    }
    for (const OffsetCommit& c : commits) {
        if (c.metadata.size() > kMaxCommitMetadataBytes) {
            return make_error(ErrorCode::invalid_argument, "commit metadata is {} bytes, limit {}",
                              c.metadata.size(), kMaxCommitMetadataBytes);
        }
    }
    std::unique_lock lock(write_mu_);
    // Yield to a waiting topic mutation so it cannot be starved by commits.
    pipeline_cv_.wait(lock, [this] { return exclusive_waiting_ == 0; });
    RIVET_TRY(check_writable());
    {
        const std::shared_lock state_lock(state_mu_);
        for (const OffsetCommit& c : commits) {
            const TopicInfo* topic = state_.find_topic(c.topic_id);
            if (topic == nullptr) {
                return make_error(ErrorCode::unknown_topic, "topic id {} does not exist",
                                  c.topic_id);
            }
            if (topic->state == TopicState::deleting) {
                return make_error(ErrorCode::topic_deleted, "topic '{}' is being deleted",
                                  topic->name);
            }
            if (c.partition >= topic->partitions) {
                return make_error(ErrorCode::unknown_partition, "topic '{}' has no partition {}",
                                  topic->name, c.partition);
            }
        }
    }
    PendingCommit mine{.entry = OffsetsCommitted{.group = std::string(group),
                                                 .commit_time_ms = clock_->wall_time_ms(),
                                                 .commits = {commits.begin(), commits.end()}}};
    commit_queue_.push_back(&mine);
    while (!mine.done) {
        if (!leader_active_) {
            lead(lock);
        } else {
            pipeline_cv_.wait(lock);
        }
    }
    return mine.result;
}

std::optional<CommittedPosition> Catalog::committed_position(std::string_view group,
                                                             std::uint64_t topic_id,
                                                             std::uint32_t partition) const {
    const std::shared_lock lock(state_mu_);
    const auto it = state_.positions.find(PositionKey{std::string(group), topic_id, partition});
    return it == state_.positions.end() ? std::nullopt
                                        : std::optional<CommittedPosition>(it->second);
}

std::vector<std::pair<PositionKey, CommittedPosition>> Catalog::committed_positions(
    std::string_view group) const {
    const std::shared_lock lock(state_mu_);
    std::vector<std::pair<PositionKey, CommittedPosition>> out;
    const PositionKey first{std::string(group), 0, 0};
    for (auto it = state_.positions.lower_bound(first);
         it != state_.positions.end() && it->first.group == group; ++it) {
        out.emplace_back(it->first, it->second);
    }
    return out;
}

bool Catalog::failed() const {
    return failed_.load();
}

std::string Catalog::failure_reason() const {
    const std::shared_lock lock(state_mu_);
    return failure_reason_;
}

CatalogState Catalog::state_copy() const {
    const std::shared_lock lock(state_mu_);
    return state_;
}

}  // namespace rivet::catalog
