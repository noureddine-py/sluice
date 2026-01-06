#include <algorithm>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <asio/steady_timer.hpp>

#include <rivet/consumer.hpp>

#include "base/checked.hpp"
#include "base/clock.hpp"
#include "base/try.hpp"
#include "client/core.hpp"
#include "client/wire.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/partition_messages.hpp"

namespace rivet {
namespace {

using client::Retry;

// After a failed fetch a partition waits this long before the next one, so
// a partition that keeps failing does not spin.
constexpr std::chrono::milliseconds kFetchRetryDelay{100};
// In-flight slots left free for heartbeats and commits.
constexpr std::uint32_t kReservedSlots = 2;

// Fetch failures that clear up by themselves: retried without telling the
// application.
bool transient(ErrorCode code) noexcept {
    return code == ErrorCode::timed_out || code == ErrorCode::cancelled
           || code == ErrorCode::unavailable || code == ErrorCode::not_sent;
}

Status validate(const ConsumerOptions& options) {
    const auto bad = [](std::string_view what) {
        return Error(ErrorCode::invalid_argument, std::string(what));
    };
    if (options.group.empty()) {
        return bad("a consumer needs a group");
    }
    if (options.topics.empty()) {
        return bad("a consumer needs at least one topic");
    }
    if (options.session_timeout <= std::chrono::milliseconds::zero()
        || options.heartbeat_interval <= std::chrono::milliseconds::zero()
        || options.heartbeat_interval >= options.session_timeout) {
        return bad("heartbeat_interval must be positive and below session_timeout");
    }
    if (options.fetch_max_wait.count() < 0
        || options.fetch_max_wait.count() > protocol::kMaxFetchWaitMs) {
        return bad("fetch_max_wait must be 0 to 30000 ms");
    }
    if (options.max_partition_fetch_bytes == 0 || options.max_in_flight_fetches == 0
        || options.max_poll_messages == 0) {
        return bad(
            "max_partition_fetch_bytes, max_in_flight_fetches and max_poll_messages must be "
            "positive");
    }
    return {};
}

}  // namespace

// Group membership and partition positions are guarded by mu_. They change
// on the application's thread (poll, commit, seek, close) and on the I/O
// thread (fetch completions, heartbeat answers); only the application's
// thread changes the set of partitions. mu_ is never held while a request is
// submitted or awaited.
class Consumer::Impl {
  public:
    Impl(const ClientOptions& client, const ConsumerOptions& options)
        : core_(client), options_(options), heartbeat_timer_(core_.io()) {
        core_.on_shutdown([this] {
            io_closed_ = true;
            heartbeat_timer_.cancel();
        });
    }

    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    // Joins the I/O thread before any member its handlers use is destroyed.
    ~Impl() { core_.close(); }

    [[nodiscard]] Status start() {
        RIVET_TRY(core_.connect());
        return rejoin();
    }

    Result<std::vector<Message>> poll(std::chrono::milliseconds timeout);
    Status commit(std::optional<std::span<const OffsetCommit>> offsets, Timeout timeout);
    Status seek(const TopicPartition& partition, std::uint64_t offset);
    Status close();

    std::vector<TopicPartition> assignment() const {
        std::scoped_lock lock(mu_);
        std::vector<TopicPartition> out;
        out.reserve(partitions_.size());
        for (const auto& [tp, state] : partitions_) {
            out.push_back(tp);
        }
        return out;
    }
    std::uint64_t generation() const {
        std::scoped_lock lock(mu_);
        return generation_;
    }
    std::string member_id() const {
        std::scoped_lock lock(mu_);
        return member_id_;
    }
    std::optional<std::uint64_t> position(const TopicPartition& partition) const {
        std::scoped_lock lock(mu_);
        const auto it = partitions_.find(partition);
        if (it == partitions_.end() || !it->second.position_known) {
            return std::nullopt;
        }
        return it->second.position;
    }

  private:
    struct PartitionState {
        bool position_known = false;
        std::uint64_t position = 0;      // the next offset poll() returns
        std::uint64_t fetch_offset = 0;  // the next offset to fetch
        std::deque<Message> buffered;    // fetched, not yet returned
        bool fetching = false;
        bool needs_reset = false;  // the position fell outside the log
        std::optional<Error> error;
        MonoTime retry_at{};
    };

    struct FetchJob {
        TopicPartition partition;
        std::uint64_t offset = 0;
        std::uint64_t epoch = 0;
    };

    [[nodiscard]] Deadline request_deadline() const {
        return Deadline::after(core_.options().request_timeout);
    }

    Status rejoin();
    Status resolve_positions();
    Status apply_reset(const TopicPartition& partition, std::uint64_t epoch, bool had_position);
    void set_position(const TopicPartition& partition, std::uint64_t epoch, std::uint64_t offset);
    [[nodiscard]] std::size_t fetch_limit() const;
    [[nodiscard]] static bool fetchable(const PartitionState& ps, MonoTime now);
    std::vector<Message> take_messages_locked();
    std::optional<Error> take_error_locked();
    std::vector<FetchJob> plan_fetches_locked();
    void submit_fetch(const FetchJob& job, std::chrono::milliseconds max_wait);
    void on_fetch(const FetchJob& job, Result<client::Reply> reply);
    void note_group_error_locked(std::uint64_t generation, ErrorCode code, bool heartbeat);

    // I/O thread
    void start_heartbeats();
    void schedule_heartbeat();
    void send_heartbeat();

    client::Core core_;
    const ConsumerOptions options_;
    asio::steady_timer heartbeat_timer_;  // I/O thread only
    bool io_closed_ = false;              // I/O thread only
    bool heartbeating_ = false;           // I/O thread only

    mutable std::mutex mu_;
    std::condition_variable changed_;  // a fetch completed, or a rejoin became necessary
    std::string member_id_;
    std::uint64_t generation_ = 0;
    std::uint64_t epoch_ = 0;  // local count of assignments; tags fetches
    bool rejoin_ = true;
    bool fresh_member_ = true;  // the next join is as a new member
    bool closed_ = false;
    std::map<TopicPartition, PartitionState> partitions_;
    std::size_t in_flight_fetches_ = 0;
    std::size_t cursor_ = 0;        // where the next delivery round starts
    std::size_t fetch_cursor_ = 0;  // where the next fetch scan starts
};

Status Consumer::Impl::rejoin() {
    for (int attempt = 0;; ++attempt) {
        std::string member;
        {
            std::scoped_lock lock(mu_);
            member = fresh_member_ ? std::string() : member_id_;
        }
        const std::optional<std::uint32_t> lease =
            checked_cast<std::uint32_t>(options_.session_timeout.count());
        if (!lease) {
            return Error(ErrorCode::invalid_argument, "session_timeout is too large");
        }
        const protocol::JoinGroupRequest request{
            .group = options_.group,
            .member_id = member,
            .session_timeout_ms = *lease,
            .topics = client::subscription_set(options_.topics)};
        Result<protocol::JoinGroupResponse> joined =
            client::call_message(core_, request, request_deadline(), Retry::once);
        if (!joined.ok()) {
            if (joined.code() == ErrorCode::unknown_member && !member.empty() && attempt == 0) {
                std::scoped_lock lock(mu_);
                fresh_member_ = true;  // the server forgot us: join as a new member
                continue;
            }
            return with_context(joined.error(), "joining the group");
        }
        const GroupMembership membership = client::from_wire(*joined);
        {
            std::scoped_lock lock(mu_);
            member_id_ = membership.member_id;
            generation_ = membership.generation;
            fresh_member_ = false;
            rejoin_ = false;
            ++epoch_;
            // Everything fetched for the old assignment is dropped; every
            // partition resumes from its committed position.
            partitions_.clear();
            for (const TopicPartition& tp : membership.assignment) {
                partitions_.emplace(tp, PartitionState{});
            }
        }
        (void)core_.post([this] { start_heartbeats(); });
        return {};
    }
}

void Consumer::Impl::set_position(const TopicPartition& partition, std::uint64_t epoch,
                                  std::uint64_t offset) {
    std::scoped_lock lock(mu_);
    if (epoch != epoch_) {
        return;
    }
    const auto it = partitions_.find(partition);
    if (it == partitions_.end()) {
        return;
    }
    PartitionState& ps = it->second;
    ps.position_known = true;
    ps.position = offset;
    ps.fetch_offset = offset;
    ps.needs_reset = false;
    ps.error.reset();
    ps.buffered.clear();
}

Status Consumer::Impl::apply_reset(const TopicPartition& partition, std::uint64_t epoch,
                                   bool had_position) {
    if (options_.reset == OffsetReset::none) {
        std::scoped_lock lock(mu_);
        if (const auto it = partitions_.find(partition);
            it != partitions_.end() && epoch == epoch_) {
            it->second.error = make_error(
                ErrorCode::offset_out_of_range,
                "{} partition {} {} and the reset policy is none; seek() to continue",
                partition.topic, partition.partition,
                had_position ? "has a position outside the log" : "has no committed position");
        }
        return {};
    }
    const OffsetQuery::Kind kind = options_.reset == OffsetReset::earliest
                                       ? OffsetQuery::Kind::earliest
                                       : OffsetQuery::Kind::latest;
    const protocol::ListOffsetsRequest request{.topic = partition.topic,
                                               .partition = partition.partition,
                                               .query = client::to_wire(kind),
                                               .timestamp_ms = 0};
    RIVET_ASSIGN_OR_RETURN(const protocol::ListOffsetsResponse offsets,
                           client::call_message(core_, request, request_deadline(), Retry::safe));
    set_position(
        partition, epoch,
        kind == OffsetQuery::Kind::earliest ? offsets.log_start_offset : offsets.high_watermark);
    return {};
}

Status Consumer::Impl::resolve_positions() {
    std::vector<TopicPartition> unknown;
    std::vector<TopicPartition> out_of_range;
    std::uint64_t epoch = 0;
    {
        std::scoped_lock lock(mu_);
        epoch = epoch_;
        for (const auto& [tp, ps] : partitions_) {
            if (!ps.position_known) {
                unknown.push_back(tp);
            } else if (ps.needs_reset) {
                out_of_range.push_back(tp);
            }
        }
    }
    if (!unknown.empty()) {
        const protocol::FetchCommittedOffsetsRequest request{
            .group = options_.group, .partitions = client::partition_set(unknown)};
        RIVET_ASSIGN_OR_RETURN(
            const protocol::FetchCommittedOffsetsResponse committed,
            client::call_message(core_, request, request_deadline(), Retry::safe));
        std::map<TopicPartition, std::optional<std::uint64_t>> answers;
        for (const protocol::CommittedOffset& entry : committed.entries) {
            answers.emplace(TopicPartition{.topic = entry.topic, .partition = entry.partition},
                            entry.offset);
        }
        // A partition missing from the answer has no committed position.
        for (const TopicPartition& tp : unknown) {
            const auto it = answers.find(tp);
            if (it != answers.end() && it->second) {
                set_position(tp, epoch, *it->second);
            } else {
                RIVET_TRY(apply_reset(tp, epoch, false));
            }
        }
    }
    for (const TopicPartition& tp : out_of_range) {
        RIVET_TRY(apply_reset(tp, epoch, true));
    }
    return {};
}

std::vector<Message> Consumer::Impl::take_messages_locked() {
    std::vector<Message> out;
    if (partitions_.empty()) {
        return out;
    }
    // Rounds start at a rotating partition so a busy one cannot starve the
    // rest; within a partition, messages leave in offset order.
    const std::size_t count = partitions_.size();
    const std::size_t start = cursor_ % count;
    ++cursor_;
    auto it = std::next(partitions_.begin(), static_cast<std::ptrdiff_t>(start));
    for (std::size_t visited = 0; visited < count && out.size() < options_.max_poll_messages;
         ++visited) {
        PartitionState& ps = it->second;
        while (!ps.buffered.empty() && out.size() < options_.max_poll_messages) {
            ps.position = ps.buffered.front().offset + 1;
            out.push_back(std::move(ps.buffered.front()));
            ps.buffered.pop_front();
        }
        if (++it == partitions_.end()) {
            it = partitions_.begin();
        }
    }
    return out;
}

std::optional<Error> Consumer::Impl::take_error_locked() {
    for (auto& [tp, ps] : partitions_) {
        if (ps.error) {
            std::optional<Error> error = std::move(ps.error);
            ps.error.reset();
            return error;
        }
    }
    return std::nullopt;
}

std::size_t Consumer::Impl::fetch_limit() const {
    std::size_t limit = options_.max_in_flight_fetches;
    if (const std::uint32_t slots = core_.stats().max_in_flight_requests; slots != 0) {
        limit = std::min<std::size_t>(limit, slots > kReservedSlots ? slots - kReservedSlots : 1);
    }
    return limit;
}

bool Consumer::Impl::fetchable(const PartitionState& ps, MonoTime now) {
    return !ps.fetching && ps.position_known && !ps.needs_reset && !ps.error && ps.buffered.empty()
           && now >= ps.retry_at;
}

std::vector<Consumer::Impl::FetchJob> Consumer::Impl::plan_fetches_locked() {
    const std::size_t limit = fetch_limit();
    std::vector<FetchJob> jobs;
    if (partitions_.empty()) {
        return jobs;
    }
    // The scan resumes after the partition fetched last, so with fewer slots
    // than partitions every partition gets its turn.
    const MonoTime now = SteadyClock::now();
    const std::size_t count = partitions_.size();
    const std::size_t start = fetch_cursor_ % count;
    auto it = std::next(partitions_.begin(), static_cast<std::ptrdiff_t>(start));
    for (std::size_t visited = 0; visited < count && in_flight_fetches_ < limit; ++visited) {
        auto& [tp, ps] = *it;
        if (fetchable(ps, now)) {
            ps.fetching = true;
            ++in_flight_fetches_;
            jobs.push_back(FetchJob{.partition = tp, .offset = ps.fetch_offset, .epoch = epoch_});
            fetch_cursor_ = start + visited + 1;
        }
        if (++it == partitions_.end()) {
            it = partitions_.begin();
        }
    }
    return jobs;
}

void Consumer::Impl::submit_fetch(const FetchJob& job, std::chrono::milliseconds max_wait) {
    const protocol::FetchRequest request{
        .topic = job.partition.topic,
        .partition = job.partition.partition,
        .offset = job.offset,
        .max_bytes = options_.max_partition_fetch_bytes,
        .max_wait_ms = static_cast<std::uint32_t>(max_wait.count())};
    Result<Bytes> body = client::encode_body(request);
    if (!body.ok()) {
        on_fetch(job, std::move(body).error());
        return;
    }
    core_.submit(
        client::Request{.type = protocol::MessageType::fetch,
                        .body = std::move(body).value(),
                        .deadline = Deadline::after(core_.options().request_timeout + max_wait),
                        .retry = Retry::safe},
        [this, job](Result<client::Reply> reply) { on_fetch(job, std::move(reply)); });
}

void Consumer::Impl::on_fetch(const FetchJob& job, Result<client::Reply> reply) {
    // Decode before taking the lock.
    Result<std::vector<Message>> messages = Error(ErrorCode::internal, "not decoded");
    std::uint64_t next_offset = job.offset;
    if (!reply.ok()) {
        messages = std::move(reply).error();
    } else if (Result<protocol::FetchResponse> fetched =
                   protocol::FetchResponse::decode(reply->body());
               !fetched.ok()) {
        messages = client::malformed_response(Retry::safe, fetched.error());
    } else {
        messages = client::decode_messages(job.partition.topic, job.partition.partition, job.offset,
                                           fetched->batches);
        if (messages.ok() && !messages->empty()) {
            next_offset = messages->back().offset + 1;
        }
    }
    {
        std::scoped_lock lock(mu_);
        --in_flight_fetches_;
        const auto it = partitions_.find(job.partition);
        if (job.epoch == epoch_ && it != partitions_.end()) {
            PartitionState& ps = it->second;
            ps.fetching = false;
            if (ps.fetch_offset != job.offset || !ps.position_known) {
                // The position moved (seek or reset) while the fetch was out.
            } else if (messages.ok()) {
                for (Message& m : *messages) {
                    ps.buffered.push_back(std::move(m));
                }
                ps.fetch_offset = next_offset;
            } else if (messages.code() == ErrorCode::offset_out_of_range) {
                ps.needs_reset = true;
            } else {
                ps.retry_at = SteadyClock::now() + kFetchRetryDelay;
                if (!transient(messages.code())) {
                    ps.error = messages.error();
                }
            }
        }
    }
    changed_.notify_all();
}

Result<std::vector<Message>> Consumer::Impl::poll(std::chrono::milliseconds timeout) {
    const Deadline deadline = Deadline::after(timeout);
    for (;;) {
        bool must_rejoin = false;
        {
            std::scoped_lock lock(mu_);
            if (closed_) {
                return Error(ErrorCode::cancelled, "the consumer is closed");
            }
            must_rejoin = rejoin_;
        }
        if (must_rejoin) {
            RIVET_TRY(rejoin());
        }
        RIVET_TRY(resolve_positions());

        std::vector<FetchJob> jobs;
        {
            std::unique_lock lock(mu_);
            if (rejoin_) {
                continue;
            }
            std::vector<Message> messages = take_messages_locked();
            if (!messages.empty()) {
                return messages;
            }
            if (std::optional<Error> error = take_error_locked()) {
                return std::move(*error);
            }
            jobs = plan_fetches_locked();
        }
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline.remaining());
        const std::chrono::milliseconds max_wait = std::min(options_.fetch_max_wait, remaining);
        for (const FetchJob& job : jobs) {
            submit_fetch(job, max_wait);
        }

        std::unique_lock lock(mu_);
        // Something poll() can act on: data or an error to return, a position
        // to resolve, or a fetch that could start now. A partition waiting
        // for a free fetch slot is not, or poll() would spin.
        const std::size_t limit = fetch_limit();
        const auto ready = [this, limit] {
            if (rejoin_ || closed_) {
                return true;
            }
            const MonoTime now = SteadyClock::now();
            const bool slot_free = in_flight_fetches_ < limit;
            return std::ranges::any_of(partitions_, [now, slot_free](const auto& entry) {
                const PartitionState& ps = entry.second;
                return !ps.buffered.empty() || ps.error || ps.needs_reset || !ps.position_known
                       || (slot_free && fetchable(ps, now));
            });
        };
        if (deadline.expired()) {
            return std::vector<Message>{};
        }
        // Wake at the deadline, or earlier when a partition's retry delay ends.
        MonoTime wake = deadline.time_point();
        for (const auto& [tp, ps] : partitions_) {
            if (!ps.fetching && ps.retry_at > SteadyClock::now()) {
                wake = std::min(wake, ps.retry_at);
            }
        }
        if (!changed_.wait_until(lock, wake, ready) && deadline.expired()) {
            return std::vector<Message>{};
        }
    }
}

void Consumer::Impl::note_group_error_locked(std::uint64_t generation, ErrorCode code,
                                             bool heartbeat) {
    if (generation != generation_) {
        return;  // about a generation already left behind
    }
    // A heartbeat is fenced only for a generation the group never issued;
    // rejoining finds out the real one. A fenced commit (a partition this
    // member does not own) changes nothing.
    if (code == ErrorCode::rebalance_required || (code == ErrorCode::fenced && heartbeat)) {
        rejoin_ = true;
    } else if (code == ErrorCode::unknown_member) {
        rejoin_ = true;
        fresh_member_ = true;  // the server no longer knows this member
    }
}

Status Consumer::Impl::commit(std::optional<std::span<const OffsetCommit>> offsets,
                              Timeout timeout) {
    std::vector<OffsetCommit> entries;
    std::string member;
    std::uint64_t generation = 0;
    {
        std::scoped_lock lock(mu_);
        if (closed_) {
            return Error(ErrorCode::not_sent, "the consumer is closed");
        }
        if (fresh_member_) {
            return Error(ErrorCode::unknown_member,
                         "this consumer is not a member of the group; poll() rejoins it");
        }
        member = member_id_;
        generation = generation_;
        if (offsets) {
            entries.assign(offsets->begin(), offsets->end());
        } else {
            for (const auto& [tp, ps] : partitions_) {
                if (ps.position_known) {
                    entries.push_back(OffsetCommit{
                        .topic = tp.topic, .partition = tp.partition, .offset = ps.position});
                }
            }
        }
    }
    if (entries.empty()) {
        return {};
    }
    RIVET_ASSIGN_OR_RETURN(std::vector<protocol::CommitEntry> set, client::commit_set(entries));
    const protocol::CommitOffsetsRequest request{.group = options_.group,
                                                 .member_id = member,
                                                 .generation = generation,
                                                 .entries = std::move(set)};
    const Deadline deadline = Deadline::after(timeout.value_or(core_.options().request_timeout));
    Result<protocol::EmptyResponse> committed =
        client::call_message(core_, request, deadline, Retry::once);
    if (!committed.ok()) {
        {
            std::scoped_lock lock(mu_);
            note_group_error_locked(generation, committed.code(), false);
        }
        return std::move(committed).error();
    }
    return {};
}

Status Consumer::Impl::seek(const TopicPartition& partition, std::uint64_t offset) {
    std::uint64_t epoch = 0;
    {
        std::scoped_lock lock(mu_);
        if (!partitions_.contains(partition)) {
            return make_error(ErrorCode::invalid_argument,
                              "{} partition {} is not assigned to this consumer", partition.topic,
                              partition.partition);
        }
        epoch = epoch_;
    }
    set_position(partition, epoch, offset);
    return {};
}

Status Consumer::Impl::close() {
    std::string member;
    {
        std::scoped_lock lock(mu_);
        if (closed_) {
            return {};
        }
        closed_ = true;
        member = fresh_member_ ? std::string() : member_id_;
    }
    changed_.notify_all();
    Status left;
    if (!member.empty()) {
        // Waiting longer than the lease is pointless: by then the server has
        // removed the member anyway.
        const Deadline deadline =
            Deadline::after(std::min(core_.options().request_timeout, options_.session_timeout));
        const protocol::LeaveGroupRequest request{.group = options_.group, .member_id = member};
        Result<protocol::EmptyResponse> answer =
            client::call_message(core_, request, deadline, Retry::once);
        if (!answer.ok()) {
            left = std::move(answer).error();
        }
    }
    core_.close();
    return left;
}

// ---- Heartbeats (I/O thread) ----

void Consumer::Impl::start_heartbeats() {
    if (heartbeating_ || io_closed_) {
        return;
    }
    heartbeating_ = true;
    schedule_heartbeat();
}

void Consumer::Impl::schedule_heartbeat() {
    if (io_closed_) {
        heartbeating_ = false;
        return;
    }
    heartbeat_timer_.expires_after(options_.heartbeat_interval);
    heartbeat_timer_.async_wait([this](const asio::error_code& ec) {
        if (ec) {
            heartbeating_ = false;
            return;
        }
        send_heartbeat();
    });
}

void Consumer::Impl::send_heartbeat() {
    std::string member;
    std::uint64_t generation = 0;
    {
        std::scoped_lock lock(mu_);
        if (closed_) {
            heartbeating_ = false;
            return;
        }
        if (!fresh_member_) {
            member = member_id_;
            generation = generation_;
        }
    }
    if (member.empty()) {
        schedule_heartbeat();  // nothing to renew until poll() rejoins
        return;
    }
    const protocol::HeartbeatRequest request{
        .group = options_.group, .member_id = member, .generation = generation};
    Result<Bytes> body = client::encode_body(request);
    if (!body.ok()) {
        schedule_heartbeat();
        return;
    }
    core_.submit(client::Request{.type = protocol::MessageType::heartbeat,
                                 .body = std::move(body).value(),
                                 .deadline = Deadline::after(options_.heartbeat_interval),
                                 .retry = Retry::safe},
                 [this, generation](const Result<client::Reply>& reply) {
                     if (!reply.ok()) {
                         {
                             std::scoped_lock lock(mu_);
                             note_group_error_locked(generation, reply.code(), true);
                         }
                         changed_.notify_all();
                     }
                     // Heartbeats are sent from the I/O thread, so this runs
                     // there too (also when the core completes it inline as
                     // it closes); scheduling stops once io_closed_ is set.
                     schedule_heartbeat();
                 });
}

// ---- Consumer ----

Consumer::Consumer(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
Consumer::Consumer(Consumer&& other) noexcept = default;
Consumer& Consumer::operator=(Consumer&& other) noexcept {
    if (this != &other) {
        (void)close();
        impl_ = std::move(other.impl_);
    }
    return *this;
}
Consumer::~Consumer() {
    (void)close();
}

Result<Consumer> Consumer::create(const ClientOptions& client, const ConsumerOptions& options) {
    RIVET_TRY(client::Core::validate(client));
    RIVET_TRY(validate(options));
    auto impl = std::make_unique<Impl>(client, options);
    RIVET_TRY(impl->start());
    return Consumer(std::move(impl));
}

Result<std::vector<Message>> Consumer::poll(std::chrono::milliseconds timeout) {
    if (!impl_) {
        return Error(ErrorCode::cancelled, "the consumer is closed");
    }
    return impl_->poll(timeout);
}

Status Consumer::commit(Timeout timeout) {
    if (!impl_) {
        return Error(ErrorCode::not_sent, "the consumer is closed");
    }
    return impl_->commit(std::nullopt, timeout);
}

Status Consumer::commit(std::span<const OffsetCommit> offsets, Timeout timeout) {
    if (!impl_) {
        return Error(ErrorCode::not_sent, "the consumer is closed");
    }
    return impl_->commit(offsets, timeout);
}

std::vector<TopicPartition> Consumer::assignment() const {
    return impl_ ? impl_->assignment() : std::vector<TopicPartition>{};
}

std::uint64_t Consumer::generation() const {
    return impl_ ? impl_->generation() : 0;
}

std::string Consumer::member_id() const {
    return impl_ ? impl_->member_id() : std::string();
}

std::optional<std::uint64_t> Consumer::position(const TopicPartition& partition) const {
    return impl_ ? impl_->position(partition) : std::nullopt;
}

Status Consumer::seek(const TopicPartition& partition, std::uint64_t offset) {
    if (!impl_) {
        return Error(ErrorCode::cancelled, "the consumer is closed");
    }
    return impl_->seek(partition, offset);
}

Status Consumer::close() {
    return impl_ ? impl_->close() : Status{};
}

}  // namespace rivet
