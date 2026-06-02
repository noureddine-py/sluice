#include "server/dispatcher.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/this_coro.hpp>
#include <asio/use_awaitable.hpp>

#include "base/assert.hpp"
#include "base/try.hpp"
#include "observability/log.hpp"
#include "server/conversions.hpp"

namespace rivet::server {
namespace {

using protocol::MessageType;

// Codes whose broker messages may carry file paths or other internal detail.
// The client gets the code with a generic message; the detail goes to the log.
bool carries_internal_detail(ErrorCode code) {
    return code == ErrorCode::internal || code == ErrorCode::io_error
           || code == ErrorCode::storage_failure || code == ErrorCode::corrupt_data;
}

// What a failed request tells the client.
Error for_client(Error error, MessageType type) {
    const ErrorCode code = error.code();
    if (code == ErrorCode::connection_lost || code == ErrorCode::outcome_unknown
        || code == ErrorCode::not_sent) {
        // Client-side codes are never sent (wire-protocol.md section 7.1).
        obs::log_error(
            "request_failed",
            {{"type", to_string(type)}, {"code", to_string(code)}, {"detail", error.message()}});
        return Error(ErrorCode::internal, "the server could not complete the request");
    }
    if (carries_internal_detail(code)) {
        obs::log_warn(
            "request_failed",
            {{"type", to_string(type)}, {"code", to_string(code)}, {"detail", error.message()}});
        return Error(code, "the server could not complete the request; see the server log");
    }
    if (code == ErrorCode::cancelled) {
        // Only the session cancels a request, and only when it is closing.
        return Error(ErrorCode::unavailable, "the connection is closing");
    }
    return error;
}

using security::Operation;
using security::ResourceKind;

// One permission a request needs: an operation on a named resource, or, with
// `any`, on at least one resource of the kind.
struct Permission {
    ResourceKind kind;
    std::string_view name;
    Operation operation;
    bool any = false;
};
using Permissions = std::vector<Permission>;

Permission on_topic(std::string_view name, Operation operation) {
    return {.kind = ResourceKind::topic, .name = name, .operation = operation};
}
Permission on_group(std::string_view name, Operation operation) {
    return {.kind = ResourceKind::group, .name = name, .operation = operation};
}
Permission on_cluster(Operation operation) {
    return {.kind = ResourceKind::cluster, .name = {}, .operation = operation};
}

// What each request needs (docs/security/threat-model.md, "Authorization").
// Checked before the broker is asked anything, so a principal without a
// permission learns nothing about whether the resource exists.
Permissions required(const protocol::CreateTopicRequest& r) {
    return {on_topic(r.name, Operation::create)};
}
Permissions required(const protocol::CreatePartitionsRequest& r) {
    // Growing a topic changes how keys map to partitions: a change to the
    // topic, like its configuration.
    return {on_topic(r.name, Operation::alter)};
}
Permissions required(const protocol::AlterTopicConfigRequest& r) {
    return {on_topic(r.name, Operation::alter)};
}
Permissions required(const protocol::DeleteTopicRequest& r) {
    return {on_topic(r.name, Operation::remove)};
}
Permissions required(const protocol::DescribeTopicRequest& r) {
    return {on_topic(r.name, Operation::describe)};
}
Permissions required(const protocol::ListTopicsRequest& /*r*/) {
    return {on_cluster(Operation::list_topics)};  // results also filtered by describe
}
Permissions required(const protocol::PublishRequest& r) {
    return {on_topic(r.topic, Operation::publish)};
}
Permissions required(const protocol::FetchRequest& r) {
    return {on_topic(r.topic, Operation::consume)};
}
Permissions required(const protocol::ListOffsetsRequest& r) {
    return {on_topic(r.topic, Operation::describe)};
}
Permissions required(const protocol::InitProducerRequest& /*r*/) {
    // An identity is useful only to a principal that may publish somewhere.
    return {Permission{
        .kind = ResourceKind::topic, .name = {}, .operation = Operation::publish, .any = true}};
}
Permissions required(const protocol::JoinGroupRequest& r) {
    Permissions out{on_group(r.group, Operation::consume)};
    for (const std::string& topic : r.topics) {
        out.push_back(on_topic(topic, Operation::consume));
    }
    return out;
}
Permissions required(const protocol::HeartbeatRequest& r) {
    return {on_group(r.group, Operation::consume)};
}
Permissions required(const protocol::CommitOffsetsRequest& r) {
    Permissions out{on_group(r.group, Operation::commit)};
    for (std::size_t i = 0; i < r.entries.size(); ++i) {
        // Entries are sorted by topic, so each topic is checked once.
        if (i == 0 || r.entries[i].topic != r.entries[i - 1].topic) {
            out.push_back(on_topic(r.entries[i].topic, Operation::consume));
        }
    }
    return out;
}
Permissions required(const protocol::FetchCommittedOffsetsRequest& r) {
    Permissions out{on_group(r.group, Operation::describe)};
    for (std::size_t i = 0; i < r.partitions.size(); ++i) {
        if (i == 0 || r.partitions[i].topic != r.partitions[i - 1].topic) {
            out.push_back(on_topic(r.partitions[i].topic, Operation::describe));
        }
    }
    return out;  // a request for every position is filtered by describe
}
Permissions required(const protocol::DescribeGroupRequest& r) {
    return {on_group(r.group, Operation::describe)};  // positions filtered by topic describe
}
Permissions required(const protocol::LeaveGroupRequest& r) {
    return {on_group(r.group, Operation::consume)};
}
Permissions required(const protocol::ServerStatusRequest& /*r*/) {
    return {on_cluster(Operation::status)};
}

Error denied(const Principal& principal, const Permission& p) {
    if (p.kind == ResourceKind::cluster) {
        return make_error(ErrorCode::permission_denied, "principal {} may not {} the cluster",
                          principal.name, to_string(p.operation));
    }
    if (p.any) {
        return make_error(ErrorCode::permission_denied, "principal {} may not {} any {}",
                          principal.name, to_string(p.operation), to_string(p.kind));
    }
    return make_error(ErrorCode::permission_denied, "principal {} may not {} {} '{}'",
                      principal.name, to_string(p.operation), to_string(p.kind), p.name);
}

// The resource of an administrative request, which the audit log records
// with its outcome; nullopt for every other request. A commit without a
// member is a manual reset of a group's positions.
template <typename Message>
std::optional<std::string> audited_resource(const Message& request) {
    if constexpr (std::is_same_v<Message, protocol::CreateTopicRequest>
                  || std::is_same_v<Message, protocol::DeleteTopicRequest>
                  || std::is_same_v<Message, protocol::AlterTopicConfigRequest>
                  || std::is_same_v<Message, protocol::CreatePartitionsRequest>) {
        return "topic:" + request.name;
    } else if constexpr (std::is_same_v<Message, protocol::CommitOffsetsRequest>) {
        if (request.member_id.empty() && request.generation == 0) {
            return "group:" + request.group;
        }
    }
    return std::nullopt;
}

// The settings a request sets, as "key=value" pairs in field order.
std::string overrides_text(const protocol::TopicConfigOverrides& c) {
    std::string out;
    const auto add = [&out](std::string_view key, const auto& value) {
        if (value) {
            out += std::format("{}{}={}", out.empty() ? "" : " ", key, *value);
        }
    };
    if (c.durability) {
        out += std::format("{}durability={}", out.empty() ? "" : " ",
                           *c.durability == protocol::Durability::fsync ? "fsync" : "os-buffered");
    }
    add("retention_ms", c.retention_ms);
    add("retention_bytes", c.retention_bytes);
    add("segment_bytes", c.segment_bytes);
    add("segment_ms", c.segment_ms);
    add("max_batch_bytes", c.max_batch_bytes);
    return out;
}

// At most this many positions of a manual reset are spelled out.
constexpr std::size_t kAuditedPositions = 8;

// What an administrative request asks to change, for the audit log: enough
// to answer "who set what". Empty for a deletion, whose effect is the name.
template <typename Message>
std::string audited_change(const Message& request) {
    if constexpr (std::is_same_v<Message, protocol::CreateTopicRequest>) {
        const std::string settings = overrides_text(request.config);
        return std::format("partitions={}{}{}", request.partitions, settings.empty() ? "" : " ",
                           settings);
    } else if constexpr (std::is_same_v<Message, protocol::CreatePartitionsRequest>) {
        return std::format("partitions={}", request.partitions);
    } else if constexpr (std::is_same_v<Message, protocol::AlterTopicConfigRequest>) {
        return overrides_text(request.config);
    } else if constexpr (std::is_same_v<Message, protocol::CommitOffsetsRequest>) {
        std::string out;
        for (std::size_t i = 0; i < request.entries.size() && i < kAuditedPositions; ++i) {
            const protocol::CommitEntry& e = request.entries[i];
            out += std::format("{}{}/{} offset={}", i == 0 ? "" : ", ", e.topic, e.partition,
                               e.offset);
        }
        if (request.entries.size() > kAuditedPositions) {
            out += std::format(", and {} more", request.entries.size() - kAuditedPositions);
        }
        return out;
    }
    return {};
}

std::string resource_name(const Permission& p) {
    if (p.kind == ResourceKind::cluster) {
        return "cluster";
    }
    return std::format("{}:{}", to_string(p.kind), p.any ? "*" : p.name);
}

}  // namespace

std::string Dispatcher::resource_of(const Request& request) {
    return std::visit(
        [](const auto& message) {
            const Permissions needed = required(message);
            return needed.empty() ? std::string() : resource_name(needed.front());
        },
        request);
}

namespace {

template <typename Message>
Result<Request> decode_as(ByteSpan body) {
    RIVET_ASSIGN_OR_RETURN(Message message, Message::decode(body));
    return Request(std::move(message));
}

// The not-ready reasons of a health report, cut to what the wire carries.
std::vector<std::string> wire_reasons(std::vector<std::string> reasons, bool ready) {
    if (!ready && reasons.empty()) {
        reasons.emplace_back("the server is not ready");
    }
    if (ready) {
        reasons.clear();
    }
    if (reasons.size() > protocol::kMaxNotReadyReasons) {
        const std::size_t dropped = reasons.size() - (protocol::kMaxNotReadyReasons - 1);
        reasons.resize(protocol::kMaxNotReadyReasons - 1);
        reasons.push_back(std::to_string(dropped) + " more reasons in the server log");
    }
    for (std::string& reason : reasons) {
        if (reason.size() > protocol::kMaxNotReadyReasonSize) {
            reason.resize(protocol::kMaxNotReadyReasonSize);
        }
    }
    return reasons;
}

}  // namespace

Bytes error_payload(const Error& error) {
    Bytes out;
    ByteWriter w(out);
    protocol::encode_error_envelope(error, w);
    return out;
}

Dispatcher::Dispatcher(broker::Broker& broker, const ServerConfig& config,
                       const Authorizer& authorizer, QuotaManager& quotas, AuditSink* audit)
    : broker_(broker),
      config_(config),
      authorizer_(authorizer),
      quotas_(quotas),
      audit_(audit),
      started_(SteadyClock::now()) {
    for (int t = 1; t < 256; ++t) {
        const auto type = static_cast<MessageType>(t);
        if (serves(type)) {
            request_seconds_.emplace(type,
                                     std::make_unique<obs::Histogram>(obs::latency_buckets()));
        }
    }
}

void Dispatcher::collect_metrics(obs::MetricsWriter& out) const {
    for (const auto& [type, histogram] : request_seconds_) {
        out.histogram("rivet_request_seconds",
                      "Time the dispatcher spent on a request, from its permission check to its "
                      "response; a Fetch includes its long-poll wait",
                      {{"request", std::string(to_string(type))}}, *histogram);
    }
}

bool Dispatcher::serves(MessageType type) noexcept {
    switch (type) {
        case MessageType::create_topic:
        case MessageType::alter_topic_config:
        case MessageType::create_partitions:
        case MessageType::delete_topic:
        case MessageType::describe_topic:
        case MessageType::list_topics:
        case MessageType::publish:
        case MessageType::fetch:
        case MessageType::list_offsets:
        case MessageType::init_producer:
        case MessageType::join_group:
        case MessageType::heartbeat:
        case MessageType::commit_offsets:
        case MessageType::fetch_committed_offsets:
        case MessageType::leave_group:
        case MessageType::describe_group:
        case MessageType::server_status:
            return true;
        case MessageType::hello:
        case MessageType::authenticate:
        case MessageType::goodbye:
            return false;
    }
    return false;
}

Result<Request> Dispatcher::decode(MessageType type, ByteSpan body) {
    switch (type) {
        case MessageType::create_topic:
            return decode_as<protocol::CreateTopicRequest>(body);
        case MessageType::alter_topic_config:
            return decode_as<protocol::AlterTopicConfigRequest>(body);
        case MessageType::create_partitions:
            return decode_as<protocol::CreatePartitionsRequest>(body);
        case MessageType::delete_topic:
            return decode_as<protocol::DeleteTopicRequest>(body);
        case MessageType::describe_topic:
            return decode_as<protocol::DescribeTopicRequest>(body);
        case MessageType::list_topics:
            return decode_as<protocol::ListTopicsRequest>(body);
        case MessageType::publish:
            return decode_as<protocol::PublishRequest>(body);
        case MessageType::fetch:
            return decode_as<protocol::FetchRequest>(body);
        case MessageType::list_offsets:
            return decode_as<protocol::ListOffsetsRequest>(body);
        case MessageType::init_producer:
            return decode_as<protocol::InitProducerRequest>(body);
        case MessageType::join_group:
            return decode_as<protocol::JoinGroupRequest>(body);
        case MessageType::heartbeat:
            return decode_as<protocol::HeartbeatRequest>(body);
        case MessageType::commit_offsets:
            return decode_as<protocol::CommitOffsetsRequest>(body);
        case MessageType::fetch_committed_offsets:
            return decode_as<protocol::FetchCommittedOffsetsRequest>(body);
        case MessageType::leave_group:
            return decode_as<protocol::LeaveGroupRequest>(body);
        case MessageType::describe_group:
            return decode_as<protocol::DescribeGroupRequest>(body);
        case MessageType::server_status:
            return decode_as<protocol::ServerStatusRequest>(body);
        case MessageType::hello:
        case MessageType::authenticate:
        case MessageType::goodbye:
            break;
    }
    return make_error(ErrorCode::unsupported, "message type {} is not a request this server runs",
                      static_cast<unsigned>(type));
}

asio::awaitable<Bytes> Dispatcher::execute(Request& request, Bytes& payload,
                                           const RequestContext& context) {
    co_return co_await std::visit(
        [this, &payload, &context](auto& message) { return run(message, payload, context); },
        request);
}

template <typename Message>
asio::awaitable<Bytes> Dispatcher::run(Message& request, Bytes& payload,
                                       const RequestContext& context) {
    // Records the duration however the request ends, denials included.
    class Timer {
      public:
        explicit Timer(obs::Histogram* histogram) : histogram_(histogram) {}
        Timer(const Timer&) = delete;
        Timer& operator=(const Timer&) = delete;
        ~Timer() {
            if (histogram_ != nullptr) {
                histogram_->observe(
                    std::chrono::duration<double>(std::chrono::steady_clock::now() - started_)
                        .count());
            }
        }

      private:
        obs::Histogram* histogram_;
        std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
    };
    const auto found = request_seconds_.find(Message::kType);
    const Timer timer(found == request_seconds_.end() ? nullptr : found->second.get());
    for (const Permission& p : required(request)) {
        const bool allowed =
            p.any ? authorizer_.allows_any(context.principal, p.kind, p.operation)
                  : authorizer_.allows(context.principal, p.kind, p.name, p.operation);
        if (!allowed) {
            if (audit_ != nullptr) {
                audit_->record("permission_denied", {{"principal", context.principal.name},
                                                     {"peer", context.peer},
                                                     {"request", to_string(Message::kType)},
                                                     {"resource", resource_name(p)},
                                                     {"operation", to_string(p.operation)}});
            }
            co_return error_payload(denied(context.principal, p));
        }
    }
    if constexpr (std::is_same_v<Message, protocol::PublishRequest>) {
        if (Status admitted = co_await admit(request, payload, context); !admitted.ok()) {
            co_return error_payload(admitted.error());
        }
    } else if constexpr (std::is_same_v<Message, protocol::FetchRequest>) {
        if (Status admitted = co_await admit(request, context); !admitted.ok()) {
            co_return error_payload(admitted.error());
        }
    }
    // Read before handle(), which may move parts of the request away.
    const std::optional<std::string> audited =
        audit_ != nullptr ? audited_resource(request) : std::nullopt;
    const std::string change = audited ? audited_change(request) : std::string();
    auto response = co_await handle(request, payload, context);
    if (audited) {
        if (response.ok()) {
            audit_->record("admin", {{"principal", context.principal.name},
                                     {"peer", context.peer},
                                     {"request", to_string(Message::kType)},
                                     {"resource", *audited},
                                     {"change", change},
                                     {"outcome", "ok"}});
        } else {
            audit_->record("admin", {{"principal", context.principal.name},
                                     {"peer", context.peer},
                                     {"request", to_string(Message::kType)},
                                     {"resource", *audited},
                                     {"change", change},
                                     {"outcome", to_string(response.code())},
                                     {"detail", response.error().message()}});
        }
    }
    if (!response.ok()) {
        co_return error_payload(for_client(std::move(response).error(), Message::kType));
    }
    // A response that breaks a wire rule would make the client close the
    // connection; report it as this request's failure instead.
    if (Status valid = response->validate(); !valid.ok()) {
        obs::log_error("invalid_response",
                       {{"type", to_string(Message::kType)}, {"detail", valid.error().message()}});
        co_return error_payload(
            Error(ErrorCode::internal, "the server produced an invalid response"));
    }
    Bytes answer = ok_payload(*response);
    if constexpr (std::is_same_v<Message, protocol::FetchRequest>) {
        quotas_.charge_fetch(context.principal.name, request.topic, answer.size());
    }
    co_return answer;
}

namespace {

// Holds a request for its quota. False if the wait was cancelled: the
// session is closing, and the request must not run unanswered.
asio::awaitable<bool> hold(std::chrono::nanoseconds delay) {
    if (delay <= std::chrono::nanoseconds::zero()) {
        co_return true;
    }
    asio::steady_timer timer(co_await asio::this_coro::executor, delay);
    asio::error_code ec;
    co_await timer.async_wait(asio::redirect_error(asio::use_awaitable, ec));
    co_return !ec;
}

Error closed_while_waiting() {
    return Error(ErrorCode::cancelled,
                 "the connection closed while the request waited for its "
                 "quota; it was not run");
}

}  // namespace

asio::awaitable<Status> Dispatcher::admit(const protocol::PublishRequest& r, const Bytes& payload,
                                          const RequestContext& context) {
    // Over a quota, a publish waits here, holding its in-flight slot, or
    // fails at once if the wait would be too long.
    RIVET_ASSIGN_OR_CO_RETURN(
        const std::chrono::nanoseconds delay,
        quotas_.admit_publish(context.principal.name, r.topic, payload.size()));
    if (!co_await hold(delay)) {
        co_return closed_while_waiting();
    }
    co_return Status{};
}

asio::awaitable<Status> Dispatcher::admit(protocol::FetchRequest& r,
                                          const RequestContext& context) {
    const FetchAdmission admission =
        quotas_.admit_fetch(context.principal.name, r.topic, r.max_bytes);
    if (!co_await hold(admission.delay)) {
        co_return closed_while_waiting();
    }
    if (admission.max_bytes) {
        r.max_bytes = *admission.max_bytes;
    }
    co_return Status{};
}

asio::awaitable<Result<protocol::TopicDescription>> Dispatcher::handle(
    protocol::CreateTopicRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_ASSIGN_OR_CO_RETURN(
        const broker::TopicDescription created,
        co_await broker_.create_topic(r.name, r.partitions,
                                      to_catalog(r.config, config_.topic_defaults)));
    co_return to_wire(created);
}

asio::awaitable<Result<protocol::TopicDescription>> Dispatcher::handle(
    protocol::AlterTopicConfigRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    const protocol::TopicConfigOverrides& c = r.config;
    if (!c.durability && !c.retention_ms && !c.retention_bytes && !c.segment_bytes && !c.segment_ms
        && !c.max_batch_bytes) {
        co_return make_error(ErrorCode::invalid_argument,
                             "AlterTopicConfig for '{}' names no setting to change", r.name);
    }
    RIVET_ASSIGN_OR_CO_RETURN(const broker::TopicDescription current,
                              broker_.describe_topic(r.name));
    // The catalog refuses a different durability or segment_bytes.
    RIVET_ASSIGN_OR_CO_RETURN(
        const broker::TopicDescription altered,
        co_await broker_.update_topic_config(r.name, to_catalog(r.config, current.info.config)));
    co_return to_wire(altered);
}

asio::awaitable<Result<protocol::TopicDescription>> Dispatcher::handle(
    protocol::CreatePartitionsRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_ASSIGN_OR_CO_RETURN(const broker::TopicDescription grown,
                              co_await broker_.add_partitions(r.name, r.partitions));
    co_return to_wire(grown);
}

asio::awaitable<Result<protocol::EmptyResponse>> Dispatcher::handle(
    protocol::DeleteTopicRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_CO_TRY(co_await broker_.delete_topic(r.name));
    co_return protocol::EmptyResponse{};
}

asio::awaitable<Result<protocol::TopicDescription>> Dispatcher::handle(
    protocol::DescribeTopicRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_ASSIGN_OR_CO_RETURN(const broker::TopicDescription description,
                              broker_.describe_topic(r.name));
    co_return to_wire(description);
}

asio::awaitable<Result<protocol::ListTopicsResponse>> Dispatcher::handle(
    protocol::ListTopicsRequest& r, Bytes& /*payload*/, const RequestContext& context) {
    std::vector<catalog::TopicInfo> topics = broker_.list_topics(r.prefix);
    std::ranges::sort(topics, {}, &catalog::TopicInfo::name);
    protocol::ListTopicsResponse out;
    for (const catalog::TopicInfo& info : topics) {
        if (!r.start_after.empty() && info.name <= r.start_after) {
            continue;
        }
        // A topic the principal may not describe is not listed.
        if (!authorizer_.allows(context.principal, ResourceKind::topic, info.name,
                                Operation::describe)) {
            continue;
        }
        if (out.topics.size() == protocol::kMaxListedTopics) {
            out.more = true;
            break;
        }
        out.topics.push_back(
            {.name = info.name, .topic_id = info.id, .partitions = info.partitions});
    }
    co_return out;
}

asio::awaitable<Result<protocol::PublishResponse>> Dispatcher::handle(
    protocol::PublishRequest& r, Bytes& payload, const RequestContext& /*context*/) {
    // The batch is the body's last field, so it runs to the end of the
    // payload. Moving it to the front turns the payload into the owned batch
    // the broker rewrites in place, without a second allocation.
    const auto offset = static_cast<std::size_t>(r.batch.data() - payload.data());
    RIVET_ASSERT(offset + r.batch.size() == payload.size(), "publish batch is the payload's tail");
    r.batch = {};
    payload.erase(payload.begin(), payload.begin() + static_cast<std::ptrdiff_t>(offset));
    RIVET_ASSIGN_OR_CO_RETURN(const broker::AppendAck ack,
                              co_await broker_.publish(r.topic, r.partition, std::move(payload)));
    co_return protocol::PublishResponse{.base_offset = ack.base_offset,
                                        .record_count = ack.record_count,
                                        .ack_level = to_wire(ack.level)};
}

asio::awaitable<Result<Dispatcher::FetchReply>> Dispatcher::handle(protocol::FetchRequest& r,
                                                                   Bytes& /*payload*/,
                                                                   const RequestContext& context) {
    // Hello guarantees the client accepts at least 64 KiB.
    RIVET_ASSERT(context.client_max_payload > kFetchResponseOverhead,
                 "client receive limit was negotiated");
    RIVET_ASSIGN_OR_CO_RETURN(
        broker::FetchResult result,
        co_await broker_.fetch(r.topic, r.partition, r.offset, r.max_bytes,
                               std::chrono::milliseconds(r.max_wait_ms),
                               context.client_max_payload - kFetchResponseOverhead));
    co_return FetchReply{.result = std::move(result)};
}

asio::awaitable<Result<protocol::ListOffsetsResponse>> Dispatcher::handle(
    protocol::ListOffsetsRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_ASSIGN_OR_CO_RETURN(
        const broker::ListOffsetsResult result,
        co_await broker_.list_offsets(r.topic, r.partition, to_broker(r.query), r.timestamp_ms));
    co_return protocol::ListOffsetsResponse{.offset = result.offset,
                                            .log_start_offset = result.log_start_offset,
                                            .high_watermark = result.high_watermark};
}

asio::awaitable<Result<protocol::InitProducerResponse>> Dispatcher::handle(
    protocol::InitProducerRequest& /*r*/, Bytes& /*payload*/, const RequestContext& /*context*/) {
    const broker::ProducerIdentity identity = broker_.init_producer();
    co_return protocol::InitProducerResponse{.producer_id = identity.producer_id,
                                             .producer_epoch = identity.producer_epoch};
}

asio::awaitable<Result<protocol::JoinGroupResponse>> Dispatcher::handle(
    protocol::JoinGroupRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_ASSIGN_OR_CO_RETURN(const consumer::JoinResult joined,
                              broker_.join_group(r.group, r.member_id, r.topics,
                                                 std::chrono::milliseconds(r.session_timeout_ms)));
    co_return to_wire(joined);
}

asio::awaitable<Result<protocol::EmptyResponse>> Dispatcher::handle(
    protocol::HeartbeatRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_CO_TRY(broker_.heartbeat(r.group, r.member_id, r.generation));
    co_return protocol::EmptyResponse{};
}

asio::awaitable<Result<protocol::EmptyResponse>> Dispatcher::handle(
    protocol::CommitOffsetsRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_CO_TRY(co_await broker_.commit_offsets(r.group, r.member_id, r.generation,
                                                 to_broker(std::move(r.entries))));
    co_return protocol::EmptyResponse{};
}

asio::awaitable<Result<protocol::FetchCommittedOffsetsResponse>> Dispatcher::handle(
    protocol::FetchCommittedOffsetsRequest& r, Bytes& /*payload*/, const RequestContext& context) {
    std::vector<std::pair<std::string, std::uint32_t>> partitions;
    partitions.reserve(r.partitions.size());
    for (protocol::TopicPartition& tp : r.partitions) {
        partitions.emplace_back(std::move(tp.topic), tp.partition);
    }
    RIVET_ASSIGN_OR_CO_RETURN(std::vector<broker::CommittedEntry> committed,
                              broker_.fetch_committed_offsets(r.group, partitions));
    // Named partitions were authorized up front; a request for every
    // position omits topics the principal may not describe.
    std::erase_if(committed, [&](const broker::CommittedEntry& e) {
        return !authorizer_.allows(context.principal, ResourceKind::topic, e.topic,
                                   Operation::describe);
    });
    if (committed.size() > protocol::kMaxCommitEntries) {
        co_return make_error(ErrorCode::resource_exhausted,
                             "group '{}' has {} committed positions, more than one response "
                             "carries ({}); name the partitions wanted",
                             r.group, committed.size(), protocol::kMaxCommitEntries);
    }
    co_return protocol::FetchCommittedOffsetsResponse{.entries = to_wire(std::move(committed))};
}

asio::awaitable<Result<protocol::DescribeGroupResponse>> Dispatcher::handle(
    protocol::DescribeGroupRequest& r, Bytes& /*payload*/, const RequestContext& context) {
    const std::optional<consumer::GroupDescription> live = broker_.describe_group(r.group);
    RIVET_ASSIGN_OR_CO_RETURN(std::vector<broker::CommittedEntry> committed,
                              broker_.fetch_committed_offsets(r.group, {}));
    if ((!live || live->members.empty()) && committed.empty()) {
        co_return make_error(ErrorCode::not_found,
                             "group '{}' has no members and no committed positions", r.group);
    }
    const auto may_describe = [&](const std::string& topic) {
        return authorizer_.allows(context.principal, ResourceKind::topic, topic,
                                  Operation::describe);
    };
    // Every partition the group is assigned or has committed, once.
    std::map<std::pair<std::string, std::uint32_t>, protocol::GroupPosition> positions;
    for (broker::CommittedEntry& e : committed) {
        protocol::GroupPosition& p = positions[{e.topic, e.partition}];
        p.committed = e.offset;
        p.metadata = std::move(e.metadata);
    }
    protocol::DescribeGroupResponse out;
    if (live && !live->members.empty()) {
        // A group whose last member left has no current generation.
        out.generation = live->generation;
        for (const consumer::MemberDescription& m : live->members) {
            protocol::GroupMember member{
                .member_id = m.member_id,
                .lease_remaining_ms = static_cast<std::uint32_t>(std::clamp<std::int64_t>(
                    m.lease_remaining.count(), 0, std::numeric_limits<std::uint32_t>::max())),
                .topics = m.topics,
                .assignment = {}};
            std::ranges::sort(member.topics);
            for (const consumer::TopicPartitions& tp : m.assignment) {
                for (const std::uint32_t partition : tp.partitions) {
                    (void)positions[{tp.topic, partition}];
                }
                member.assignment.push_back(
                    protocol::TopicAssignment{.topic = tp.topic, .partitions = tp.partitions});
            }
            std::ranges::sort(member.assignment, {}, &protocol::TopicAssignment::topic);
            out.members.push_back(std::move(member));
        }
        std::ranges::sort(out.members, {}, &protocol::GroupMember::member_id);
    }
    if (out.members.size() > protocol::kMaxDescribedMembers) {
        co_return make_error(ErrorCode::resource_exhausted,
                             "group '{}' has {} members, more than one response carries ({})",
                             r.group, out.members.size(), protocol::kMaxDescribedMembers);
    }
    // One snapshot of each topic's high watermarks; partitions of topics the
    // principal may not describe, or that no longer exist, are left out.
    std::map<std::string, std::optional<broker::TopicDescription>> topics;
    for (auto& [key, position] : positions) {
        const auto& [topic, partition] = key;
        auto [it, inserted] = topics.try_emplace(topic);
        if (inserted && may_describe(topic)) {
            Result<broker::TopicDescription> described = broker_.describe_topic(topic);
            if (described.ok()) {
                it->second = std::move(described).value();
            }
        }
        if (!it->second || partition >= it->second->partitions.size()) {
            continue;
        }
        position.topic = topic;
        position.partition = partition;
        position.high_watermark = it->second->partitions[partition].offsets.high_watermark;
        if (position.committed) {
            position.lag = position.high_watermark > *position.committed
                               ? position.high_watermark - *position.committed
                               : 0;
        }
        out.positions.push_back(std::move(position));
    }
    if (out.positions.size() > protocol::kMaxCommitEntries) {
        co_return make_error(ErrorCode::resource_exhausted,
                             "group '{}' has {} positions, more than one response carries ({})",
                             r.group, out.positions.size(), protocol::kMaxCommitEntries);
    }
    co_return out;
}

asio::awaitable<Result<protocol::EmptyResponse>> Dispatcher::handle(
    protocol::LeaveGroupRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_CO_TRY(broker_.leave_group(r.group, r.member_id));
    co_return protocol::EmptyResponse{};
}

asio::awaitable<Result<protocol::ServerStatusResponse>> Dispatcher::handle(
    protocol::ServerStatusRequest& /*r*/, Bytes& /*payload*/, const RequestContext& /*context*/) {
    broker::HealthReport health = broker_.health();
    const auto uptime =
        std::chrono::duration_cast<std::chrono::milliseconds>(SteadyClock::now() - started_);
    co_return protocol::ServerStatusResponse{
        .server_version = std::string(kServerVersion),
        .incarnation = health.incarnation,
        .uptime_ms = static_cast<std::uint64_t>(uptime.count()),
        .ready = health.ready,
        .not_ready_reasons = wire_reasons(std::move(health.not_ready_reasons), health.ready),
    };
}

}  // namespace rivet::server
