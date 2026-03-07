#include <algorithm>
#include <condition_variable>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <asio/steady_timer.hpp>

#include <rivet/producer.hpp>

#include "base/clock.hpp"
#include "base/try.hpp"
#include "client/core.hpp"
#include "client/wire.hpp"
#include "protocol/partition_messages.hpp"
#include "protocol/producer_messages.hpp"
#include "protocol/topic_messages.hpp"
#include "record/batch_builder.hpp"

namespace rivet {

std::uint32_t partition_for_key(std::string_view key, std::uint32_t partition_count) noexcept {
    constexpr std::uint64_t kOffsetBasis = 0xcbf29ce484222325ULL;
    constexpr std::uint64_t kPrime = 0x100000001b3ULL;
    std::uint64_t hash = kOffsetBasis;
    for (const char c : key) {
        hash ^= static_cast<std::uint8_t>(c);
        hash *= kPrime;
    }
    return static_cast<std::uint32_t>(hash % partition_count);
}

namespace {

using client::Retry;

// Topics whose metadata the producer remembers. Partition counts never
// change, so the cache needs no expiry; the bound only limits memory.
constexpr std::size_t kMaxCachedTopics = 10'000;

// A Publish body adds the topic (string16), the partition and the batch
// length prefix to the batch.
constexpr std::size_t kPublishOverhead = 2 + 4 + 4;

// The server remembers the last 5 batches of each producer per partition
// (delivery.md section 7). With at most that many in flight per partition,
// every batch re-sent after a lost connection is still in the window.
constexpr std::size_t kMaxIdempotentInFlight = 5;

// Wait before asking again for a producer identity after a failed attempt.
constexpr std::chrono::milliseconds kRenewRetryDelay{200};

template <typename Predicate>
bool wait_until(std::condition_variable& cv, std::unique_lock<std::mutex>& lock, Deadline deadline,
                Predicate predicate) {
    if (deadline.is_never()) {
        cv.wait(lock, predicate);
        return true;
    }
    return cv.wait_until(lock, deadline.time_point(), predicate);
}

}  // namespace

// State shared by user threads (send, flush, close) and the I/O thread
// (linger timer, publish completions) is guarded by mu_. Lock order: mu_,
// then the core's own mutex (taken by submit() and post()); mu_ is never held
// while a completion runs or while calling core_.close().
class Producer::Impl {
  public:
    Impl(const ClientOptions& client, const ProducerOptions& options)
        : core_(client),
          options_(options),
          codec_(options.compression == Compression::zstd ? record::Compression::zstd
                                                          : record::Compression::none),
          linger_timer_(core_.io()),
          renew_timer_(core_.io()) {
        core_.on_shutdown([this] {
            io_closed_ = true;
            linger_timer_.cancel();
            renew_timer_.cancel();
        });
    }

    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    // Joins the I/O thread before any member its handlers use is destroyed.
    ~Impl() { core_.close(); }

    // Connects and, for an idempotent producer, obtains its identity.
    [[nodiscard]] Status connect();

    std::future<Result<RecordMetadata>> send(std::string_view topic,
                                             std::optional<std::uint32_t> partition, Record record);
    Status flush(std::chrono::milliseconds timeout);
    void close(std::chrono::milliseconds timeout) noexcept;
    ProducerStats stats() const;

  private:
    using Promise = std::promise<Result<RecordMetadata>>;
    using Key = std::pair<std::string, std::uint32_t>;

    struct TopicMeta {
        std::uint32_t partitions = 0;
        std::uint32_t max_batch_bytes = 0;  // the largest batch this producer builds
    };

    struct OpenBatch {
        OpenBatch(const record::BatchLimits& limits, record::Compression codec, int level)
            : builder(limits, codec, level) {}

        record::BatchBuilder builder;
        std::vector<Promise> promises;
        std::size_t bytes = 0;           // buffer accounting
        std::uint64_t first_record = 0;  // sequence of its first record
        MonoTime linger_until{};
        Deadline delivery = Deadline::never();
    };

    // A batch whose records are final. It is encoded when it is handed to
    // the connection, because only then is its sequence number known.
    struct Sealed {
        std::string topic;
        std::uint32_t partition = 0;
        record::BatchBuilder builder;
        std::vector<Promise> promises;
        std::size_t bytes = 0;
        std::uint64_t first_record = 0;
        Deadline delivery = Deadline::never();
        // Set for an idempotent producer when the batch is handed over.
        std::optional<record::ProducerInfo> producer{};
        std::uint64_t identity = 0;  // the identity generation it was stamped with
    };

    // The identity the server handed out (InitProducer). A new one is
    // obtained after any batch fails for good, because the failed batch
    // leaves its partition's sequence in an unknown state; the generation
    // counts identities.
    struct Identity {
        std::uint64_t producer_id = 0;
        std::uint16_t producer_epoch = 0;
        std::uint64_t generation = 0;
    };

    struct Sequence {
        std::uint64_t generation = 0;  // the identity `next` belongs to
        std::uint32_t next = 0;
        std::size_t in_flight = 0;
    };

    [[nodiscard]] Result<TopicMeta> topic_meta(std::string_view topic, Deadline deadline);
    void seal_locked(std::map<Key, OpenBatch>::iterator it);
    void release_locked(std::size_t bytes, std::size_t records, std::uint64_t first_record);
    void drain();
    void submit(Sealed batch);
    void complete(Sealed& batch, Result<client::Reply> reply);
    void on_linger();
    void renew_identity();

    client::Core core_;
    const ProducerOptions options_;
    const record::Compression codec_;
    asio::steady_timer linger_timer_;  // I/O thread only
    asio::steady_timer renew_timer_;   // I/O thread only
    bool io_closed_ = false;           // I/O thread only

    mutable std::mutex mu_;
    std::condition_variable space_;  // buffer space freed, or closed
    std::condition_variable idle_;   // a batch completed
    std::map<Key, OpenBatch> open_;
    std::list<Sealed> ready_;  // in seal order
    std::size_t in_flight_ = 0;
    std::size_t buffered_bytes_ = 0;
    std::size_t buffered_records_ = 0;
    std::uint64_t next_record_ = 1;
    // First-record sequences of the batches not yet completed: flush() waits
    // until none is at or below the last record accepted before it.
    std::multiset<std::uint64_t> outstanding_;
    bool closed_ = false;
    bool linger_scheduled_ = false;  // the linger timer is armed or about to be
    std::map<std::string, TopicMeta, std::less<>> topics_;
    std::map<std::string, std::uint32_t, std::less<>> sticky_;
    // Idempotent producers only.
    std::optional<Identity> identity_;
    bool renewing_ = false;  // a new identity has been asked for
    std::map<Key, Sequence> sequences_;
};

Status Producer::Impl::connect() {
    RIVET_TRY(core_.connect());
    if (!options_.idempotent) {
        return {};
    }
    RIVET_ASSIGN_OR_RETURN(
        const protocol::InitProducerResponse init,
        client::call_message(core_, protocol::InitProducerRequest{},
                             Deadline::after(core_.options().request_timeout), Retry::safe));
    std::scoped_lock lock(mu_);
    identity_ = Identity{
        .producer_id = init.producer_id, .producer_epoch = init.producer_epoch, .generation = 1};
    return {};
}

Result<Producer::Impl::TopicMeta> Producer::Impl::topic_meta(std::string_view topic,
                                                             Deadline deadline) {
    {
        std::scoped_lock lock(mu_);
        if (const auto it = topics_.find(topic); it != topics_.end()) {
            return it->second;
        }
    }
    const protocol::DescribeTopicRequest request{.name = std::string(topic)};
    RIVET_ASSIGN_OR_RETURN(const protocol::TopicDescription described,
                           client::call_message(core_, request, deadline, Retry::safe));
    if (described.partitions.empty()) {
        return make_error(ErrorCode::protocol_error, "topic {} has no partitions", topic);
    }
    const std::size_t payload_room =
        std::max<std::size_t>(core_.peer_max_payload(), protocol::kHandshakePayloadLimit)
        - kPublishOverhead - topic.size();
    const TopicMeta meta{.partitions = static_cast<std::uint32_t>(described.partitions.size()),
                         .max_batch_bytes = static_cast<std::uint32_t>(std::min<std::size_t>(
                             described.config.max_batch_bytes, payload_room))};
    std::scoped_lock lock(mu_);
    if (topics_.size() >= kMaxCachedTopics) {
        topics_.erase(topics_.begin());
    }
    topics_.insert_or_assign(std::string(topic), meta);
    return meta;
}

std::future<Result<RecordMetadata>> Producer::Impl::send(std::string_view topic,
                                                         std::optional<std::uint32_t> partition,
                                                         Record record) {
    Promise promise;
    std::future<Result<RecordMetadata>> future = promise.get_future();
    const auto fail = [&promise, &future](Error error) {
        promise.set_value(std::move(error));
        return std::move(future);
    };
    const Deadline block = Deadline::after(options_.max_block);
    const std::size_t size = client::encoded_record_size(record);
    if (size > options_.max_buffered_bytes) {
        return fail(make_error(ErrorCode::record_too_large,
                               "the record is {} bytes, more than max_buffered_bytes ({})", size,
                               options_.max_buffered_bytes));
    }
    Result<TopicMeta> meta = topic_meta(topic, block);
    if (!meta.ok()) {
        return fail(std::move(meta).error());
    }
    if (partition && *partition >= meta->partitions) {
        return fail(make_error(ErrorCode::unknown_partition, "topic {} has {} partitions, not {}",
                               topic, meta->partitions, *partition + 1));
    }

    bool kick = false;
    bool arm = false;
    {
        std::unique_lock lock(mu_);
        const bool room = wait_until(space_, lock, block, [&] {
            return closed_ || buffered_bytes_ + size <= options_.max_buffered_bytes;
        });
        if (closed_) {
            return fail(Error(ErrorCode::not_sent, "the producer is closed"));
        }
        if (!room) {
            return fail(make_error(ErrorCode::resource_exhausted,
                                   "the producer buffer stayed full for {} ms ({} of {} bytes "
                                   "buffered); the record was not accepted",
                                   options_.max_block.count(), buffered_bytes_,
                                   options_.max_buffered_bytes));
        }
        std::uint32_t target = 0;
        if (partition) {
            target = *partition;
        } else if (record.key) {
            target = partition_for_key(*record.key, meta->partitions);
        } else {
            target = sticky_[std::string(topic)] % meta->partitions;
        }
        const Key key{std::string(topic), target};
        const std::int64_t now_ms = system_clock().wall_time_ms();
        const record::BatchLimits limits = client::client_batch_limits(meta->max_batch_bytes);
        auto it = open_.find(key);
        Status added = it == open_.end() ? Status(Error(ErrorCode::resource_exhausted, "no batch"))
                                         : client::add_record(it->second.builder, record, now_ms);
        if (added.code() == ErrorCode::resource_exhausted) {
            // No open batch, or it is full: seal it and start another.
            if (it != open_.end()) {
                seal_locked(it);
                kick = true;
            }
            it = open_.try_emplace(key, limits, codec_, options_.compression_level).first;
            OpenBatch& fresh = it->second;
            fresh.first_record = next_record_;
            fresh.linger_until = SteadyClock::now() + options_.linger;
            fresh.delivery = Deadline::after(options_.delivery_timeout);
            added = client::add_record(fresh.builder, record, now_ms);
            if (!added.ok()) {
                open_.erase(it);
                return fail(std::move(added).error());
            }
            outstanding_.insert(fresh.first_record);
            if (!linger_scheduled_ && options_.linger > std::chrono::milliseconds::zero()) {
                linger_scheduled_ = true;
                arm = true;
            }
        } else if (!added.ok()) {
            return fail(std::move(added).error());
        }
        OpenBatch& batch = it->second;
        batch.promises.push_back(std::move(promise));
        batch.bytes += size;
        buffered_bytes_ += size;
        ++buffered_records_;
        ++next_record_;
        if (batch.builder.encoded_size() >= options_.batch_bytes
            || options_.linger <= std::chrono::milliseconds::zero()) {
            seal_locked(it);
            kick = true;
        }
    }
    if (kick) {
        (void)core_.post([this] { drain(); });
    }
    if (arm) {
        (void)core_.post([this] { on_linger(); });
    }
    return future;
}

void Producer::Impl::seal_locked(std::map<Key, OpenBatch>::iterator it) {
    OpenBatch& open = it->second;
    if (!open.builder.empty()) {
        const std::string& topic = it->first.first;
        const std::uint32_t partition = it->first.second;
        if (const auto meta = topics_.find(topic); meta != topics_.end()) {
            std::uint32_t& sticky = sticky_[topic];
            if (sticky % meta->second.partitions == partition) {
                ++sticky;  // unkeyed records move on to the next partition
            }
        }
        ready_.push_back(Sealed{.topic = topic,
                                .partition = partition,
                                .builder = std::move(open.builder),
                                .promises = std::move(open.promises),
                                .bytes = open.bytes,
                                .first_record = open.first_record,
                                .delivery = open.delivery});
    }
    open_.erase(it);
}

void Producer::Impl::release_locked(std::size_t bytes, std::size_t records,
                                    std::uint64_t first_record) {
    buffered_bytes_ -= bytes;
    buffered_records_ -= records;
    if (const auto it = outstanding_.find(first_record); it != outstanding_.end()) {
        outstanding_.erase(it);
    }
}

void Producer::Impl::drain() {
    std::vector<Sealed> batches;
    std::vector<Promise> expired;
    {
        std::scoped_lock lock(mu_);
        // Partitions whose next batch must wait; later batches of a blocked
        // partition wait behind it, so each partition keeps its order.
        std::set<Key> blocked;
        for (auto it = ready_.begin();
             it != ready_.end() && in_flight_ < options_.max_in_flight_batches;) {
            if (it->delivery.expired()) {
                release_locked(it->bytes, it->promises.size(), it->first_record);
                for (Promise& p : it->promises) {
                    expired.push_back(std::move(p));
                }
                it = ready_.erase(it);
                continue;
            }
            Key key{it->topic, it->partition};
            if (blocked.contains(key)) {
                ++it;
                continue;
            }
            if (identity_) {
                if (renewing_) {
                    break;  // every partition waits for the new identity
                }
                Sequence& sequence = sequences_[key];
                if (sequence.generation != identity_->generation) {
                    sequence.generation = identity_->generation;
                    sequence.next = 0;  // a new identity starts every partition at 0
                }
                if (sequence.in_flight >= kMaxIdempotentInFlight) {
                    blocked.insert(std::move(key));
                    ++it;
                    continue;
                }
                it->producer = record::ProducerInfo{.producer_id = identity_->producer_id,
                                                    .producer_epoch = identity_->producer_epoch,
                                                    .base_sequence = sequence.next};
                it->identity = identity_->generation;
                ++sequence.in_flight;
                if (sequence.next == std::numeric_limits<std::uint32_t>::max()) {
                    renewing_ = true;  // the sequence space is used up
                } else {
                    ++sequence.next;
                }
            }
            ++in_flight_;
            batches.push_back(std::move(*it));
            it = ready_.erase(it);
        }
    }
    for (Promise& p : expired) {
        p.set_value(
            Error(ErrorCode::not_sent, "delivery_timeout passed before the batch could be sent"));
    }
    if (!expired.empty()) {
        space_.notify_all();
        idle_.notify_all();
    }
    // Handed over in seal order from this one thread, so the core writes the
    // batches of each partition in order (also when it re-sends them).
    for (Sealed& batch : batches) {
        submit(std::move(batch));
    }
}

void Producer::Impl::submit(Sealed batch) {
    const Bytes encoded = batch.builder.finish(0, batch.producer);
    const protocol::PublishRequest request{
        .topic = batch.topic, .partition = batch.partition, .batch = encoded};
    Result<Bytes> body = client::encode_body(request);
    auto shared = std::make_shared<Sealed>(std::move(batch));
    if (!body.ok()) {
        complete(*shared, std::move(body).error());
        return;
    }
    // A deduplicating producer's batch may be re-sent after a lost
    // connection: the server answers a repeat with the original offsets.
    const Retry retry = shared->producer ? Retry::idempotent : Retry::once;
    core_.submit(
        client::Request{.type = protocol::MessageType::publish,
                        .body = std::move(body).value(),
                        .deadline = shared->delivery,
                        .retry = retry},
        [this, shared](Result<client::Reply> reply) { complete(*shared, std::move(reply)); });
}

void Producer::Impl::complete(Sealed& batch, Result<client::Reply> reply) {
    Status failure;
    std::optional<protocol::PublishResponse> ack;
    if (!reply.ok()) {
        failure = std::move(reply).error();
    } else if (Result<protocol::PublishResponse> decoded =
                   protocol::PublishResponse::decode(reply->body());
               !decoded.ok()) {
        failure = client::malformed_response(Retry::once, decoded.error());
    } else if (decoded->record_count != batch.promises.size()) {
        failure = make_error(ErrorCode::outcome_unknown,
                             "the server acknowledged {} records of a batch of {}",
                             decoded->record_count, batch.promises.size());
    } else {
        ack = *decoded;
    }
    bool renew = false;
    {
        std::scoped_lock lock(mu_);
        if (batch.producer && identity_) {
            Sequence& sequence = sequences_[Key{batch.topic, batch.partition}];
            if (sequence.in_flight > 0) {
                --sequence.in_flight;
            }
            if (!ack) {
                if (batch.identity == identity_->generation) {
                    // Whether this batch was appended is unknown or it was
                    // refused: either way its sequence cannot be followed
                    // safely. Later batches go out under a new identity.
                    renew = !renewing_;
                    renewing_ = true;
                } else if (failure.code() == ErrorCode::invalid_argument) {
                    failure = make_error(
                        ErrorCode::invalid_argument,
                        "not appended: an earlier batch for this partition failed, so the "
                        "server refused this one as out of sequence; sending it again is safe "
                        "({})",
                        failure.error().message());
                }
            }
        }
        // Futures are completed before the space is released, so flush()
        // returns only once they are ready.
        for (std::size_t i = 0; i < batch.promises.size(); ++i) {
            if (ack) {
                const PublishResult result = client::from_wire(*ack);
                batch.promises[i].set_value(RecordMetadata{.topic = batch.topic,
                                                           .partition = batch.partition,
                                                           .offset = result.base_offset + i,
                                                           .ack_level = result.ack_level});
            } else {
                batch.promises[i].set_value(failure.error());
            }
        }
        --in_flight_;
        release_locked(batch.bytes, batch.promises.size(), batch.first_record);
    }
    space_.notify_all();
    idle_.notify_all();
    if (core_.closed()) {
        return;
    }
    if (renew) {
        renew_identity();
    }
    drain();
}

void Producer::Impl::renew_identity() {
    Result<Bytes> body = client::encode_body(protocol::InitProducerRequest{});
    if (!body.ok()) {
        return;
    }
    core_.submit(
        client::Request{.type = protocol::MessageType::init_producer,
                        .body = std::move(body).value(),
                        .deadline = Deadline::after(core_.options().request_timeout),
                        .retry = Retry::safe},
        [this](Result<client::Reply> reply) {
            Result<protocol::InitProducerResponse> init =
                reply.ok() ? protocol::InitProducerResponse::decode(reply->body())
                           : Result<protocol::InitProducerResponse>(std::move(reply).error());
            if (init.ok()) {
                {
                    std::scoped_lock lock(mu_);
                    const std::uint64_t generation = identity_ ? identity_->generation + 1 : 1;
                    identity_ = Identity{.producer_id = init->producer_id,
                                         .producer_epoch = init->producer_epoch,
                                         .generation = generation};
                    renewing_ = false;
                }
                drain();
                return;
            }
            // Batches keep waiting (until their delivery timeout); ask again.
            if (io_closed_ || core_.closed()) {
                return;
            }
            renew_timer_.expires_after(kRenewRetryDelay);
            renew_timer_.async_wait([this](const asio::error_code& ec) {
                if (!ec) {
                    renew_identity();
                    drain();  // fails batches whose delivery timeout passed
                }
            });
        });
}

void Producer::Impl::on_linger() {
    std::optional<MonoTime> next;
    bool sealed = false;
    {
        std::scoped_lock lock(mu_);
        const MonoTime now = SteadyClock::now();
        for (auto it = open_.begin(); it != open_.end();) {
            if (it->second.linger_until <= now) {
                seal_locked(it++);
                sealed = true;
            } else {
                next = next ? std::min(*next, it->second.linger_until) : it->second.linger_until;
                ++it;
            }
        }
        linger_scheduled_ = next.has_value() && !io_closed_;
    }
    if (sealed) {
        drain();
    }
    if (next && !io_closed_) {
        linger_timer_.expires_at(*next);
        linger_timer_.async_wait([this](const asio::error_code& ec) {
            if (!ec) {
                on_linger();
            }
        });
    }
}

Status Producer::Impl::flush(std::chrono::milliseconds timeout) {
    const Deadline deadline = Deadline::after(timeout);
    std::uint64_t last = 0;
    {
        std::scoped_lock lock(mu_);
        last = next_record_ - 1;
        for (auto it = open_.begin(); it != open_.end();) {
            seal_locked(it++);
        }
    }
    (void)core_.post([this] { drain(); });
    std::unique_lock lock(mu_);
    const bool done = wait_until(idle_, lock, deadline, [this, last] {
        return outstanding_.empty() || *outstanding_.begin() > last;
    });
    if (!done) {
        return make_error(ErrorCode::timed_out, "{} records are still outstanding after {} ms",
                          buffered_records_, timeout.count());
    }
    return {};
}

void Producer::Impl::close(std::chrono::milliseconds timeout) noexcept {
    {
        std::scoped_lock lock(mu_);
        closed_ = true;
    }
    space_.notify_all();
    if (timeout > std::chrono::milliseconds::zero()) {
        (void)flush(timeout);
    }
    // Records never handed to the connection fail now; batches in flight are
    // completed by the core as it closes.
    std::vector<Promise> unsent;
    {
        std::scoped_lock lock(mu_);
        for (auto it = open_.begin(); it != open_.end();) {
            seal_locked(it++);
        }
        for (Sealed& batch : ready_) {
            release_locked(batch.bytes, batch.promises.size(), batch.first_record);
            for (Promise& p : batch.promises) {
                unsent.push_back(std::move(p));
            }
        }
        ready_.clear();
    }
    for (Promise& p : unsent) {
        p.set_value(
            Error(ErrorCode::not_sent, "the producer was closed before the record was sent"));
    }
    idle_.notify_all();
    core_.close();
}

ProducerStats Producer::Impl::stats() const {
    std::scoped_lock lock(mu_);
    return ProducerStats{.buffered_bytes = buffered_bytes_,
                         .buffered_records = buffered_records_,
                         .in_flight_batches = in_flight_,
                         .producer_id = identity_ ? identity_->producer_id : 0};
}

// ---- Producer ----

Producer::Producer(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
Producer::Producer(Producer&& other) noexcept = default;
Producer& Producer::operator=(Producer&& other) noexcept {
    if (this != &other) {
        close();
        impl_ = std::move(other.impl_);
    }
    return *this;
}
Producer::~Producer() {
    close();
}

Result<Producer> Producer::create(const ClientOptions& client, const ProducerOptions& options) {
    RIVET_TRY(client::Core::validate(client));
    if (options.max_buffered_bytes == 0 || options.batch_bytes == 0
        || options.max_in_flight_batches == 0) {
        return Error(ErrorCode::invalid_argument,
                     "max_buffered_bytes, batch_bytes and max_in_flight_batches must be positive");
    }
    if (options.compression == Compression::zstd
        && (options.compression_level < 1 || options.compression_level > 19)) {
        return Error(ErrorCode::invalid_argument, "compression_level must be 1 to 19");
    }
    if (options.linger.count() < 0 || options.max_block.count() < 0
        || options.delivery_timeout.count() <= 0) {
        return Error(
            ErrorCode::invalid_argument,
            "linger and max_block must not be negative, delivery_timeout must be positive");
    }
    auto impl = std::make_unique<Impl>(client, options);
    RIVET_TRY(impl->connect());
    return Producer(std::move(impl));
}

std::future<Result<RecordMetadata>> Producer::send(std::string_view topic, Record record) {
    if (!impl_) {
        std::promise<Result<RecordMetadata>> closed;
        closed.set_value(Error(ErrorCode::not_sent, "the producer is closed"));
        return closed.get_future();
    }
    return impl_->send(topic, std::nullopt, std::move(record));
}

std::future<Result<RecordMetadata>> Producer::send(std::string_view topic, std::uint32_t partition,
                                                   Record record) {
    if (!impl_) {
        std::promise<Result<RecordMetadata>> closed;
        closed.set_value(Error(ErrorCode::not_sent, "the producer is closed"));
        return closed.get_future();
    }
    return impl_->send(topic, partition, std::move(record));
}

Status Producer::flush(std::chrono::milliseconds timeout) {
    if (!impl_) {
        return {};
    }
    return impl_->flush(timeout);
}

void Producer::close(std::chrono::milliseconds timeout) noexcept {
    if (impl_) {
        impl_->close(timeout);
    }
}

ProducerStats Producer::stats() const {
    return impl_ ? impl_->stats() : ProducerStats{};
}

}  // namespace rivet
