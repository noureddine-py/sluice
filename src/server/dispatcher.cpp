#include "server/dispatcher.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <string>
#include <utility>
#include <vector>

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

// The topic or group a request names, for authorization.
std::string_view resource_of(const protocol::CreateTopicRequest& r) {
    return r.name;
}
std::string_view resource_of(const protocol::DeleteTopicRequest& r) {
    return r.name;
}
std::string_view resource_of(const protocol::DescribeTopicRequest& r) {
    return r.name;
}
std::string_view resource_of(const protocol::ListTopicsRequest& /*r*/) {
    return {};
}
std::string_view resource_of(const protocol::PublishRequest& r) {
    return r.topic;
}
std::string_view resource_of(const protocol::FetchRequest& r) {
    return r.topic;
}
std::string_view resource_of(const protocol::ListOffsetsRequest& r) {
    return r.topic;
}
std::string_view resource_of(const protocol::InitProducerRequest& /*r*/) {
    return {};
}
std::string_view resource_of(const protocol::JoinGroupRequest& r) {
    return r.group;
}
std::string_view resource_of(const protocol::HeartbeatRequest& r) {
    return r.group;
}
std::string_view resource_of(const protocol::CommitOffsetsRequest& r) {
    return r.group;
}
std::string_view resource_of(const protocol::FetchCommittedOffsetsRequest& r) {
    return r.group;
}
std::string_view resource_of(const protocol::LeaveGroupRequest& r) {
    return r.group;
}
std::string_view resource_of(const protocol::ServerStatusRequest& /*r*/) {
    return {};
}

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
                       const Authorizer& authorizer)
    : broker_(broker), config_(config), authorizer_(authorizer), started_(SteadyClock::now()) {}

bool Dispatcher::serves(MessageType type) noexcept {
    switch (type) {
        case MessageType::create_topic:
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
    if (Status allowed =
            authorizer_.authorize(context.principal, Message::kType, resource_of(request));
        !allowed.ok()) {
        co_return error_payload(for_client(std::move(allowed).error(), Message::kType));
    }
    auto response = co_await handle(request, payload, context);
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
    co_return ok_payload(*response);
}

asio::awaitable<Result<protocol::TopicDescription>> Dispatcher::handle(
    protocol::CreateTopicRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    RIVET_ASSIGN_OR_CO_RETURN(
        const broker::TopicDescription created,
        co_await broker_.create_topic(r.name, r.partitions,
                                      to_catalog(r.config, config_.topic_defaults)));
    co_return to_wire(created);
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
    protocol::ListTopicsRequest& r, Bytes& /*payload*/, const RequestContext& /*context*/) {
    std::vector<catalog::TopicInfo> topics = broker_.list_topics(r.prefix);
    std::ranges::sort(topics, {}, &catalog::TopicInfo::name);
    protocol::ListTopicsResponse out;
    for (const catalog::TopicInfo& info : topics) {
        if (!r.start_after.empty() && info.name <= r.start_after) {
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
    protocol::FetchCommittedOffsetsRequest& r, Bytes& /*payload*/,
    const RequestContext& /*context*/) {
    std::vector<std::pair<std::string, std::uint32_t>> partitions;
    partitions.reserve(r.partitions.size());
    for (protocol::TopicPartition& tp : r.partitions) {
        partitions.emplace_back(std::move(tp.topic), tp.partition);
    }
    RIVET_ASSIGN_OR_CO_RETURN(std::vector<broker::CommittedEntry> committed,
                              broker_.fetch_committed_offsets(r.group, partitions));
    if (committed.size() > protocol::kMaxCommitEntries) {
        co_return make_error(ErrorCode::resource_exhausted,
                             "group '{}' has {} committed positions, more than one response "
                             "carries ({}); name the partitions wanted",
                             r.group, committed.size(), protocol::kMaxCommitEntries);
    }
    co_return protocol::FetchCommittedOffsetsResponse{.entries = to_wire(std::move(committed))};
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
