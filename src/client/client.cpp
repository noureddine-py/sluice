#include <limits>
#include <memory>
#include <string>
#include <utility>

#include <rivet/client.hpp>

#include "base/clock.hpp"
#include "base/try.hpp"
#include "client/core.hpp"
#include "client/wire.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/partition_messages.hpp"
#include "protocol/status_messages.hpp"
#include "protocol/topic_messages.hpp"

#ifndef RIVET_SDK_VERSION
#error "RIVET_SDK_VERSION must be defined by the build"
#endif

namespace rivet {

using client::Retry;

class Client::Impl {
  public:
    explicit Impl(const ClientOptions& options) : core(options) {}

    [[nodiscard]] Deadline deadline(Timeout timeout) const {
        return Deadline::after(timeout.value_or(core.options().request_timeout));
    }

    client::Core core;
};

namespace {

Error closed_client(Retry retry) {
    return retry == Retry::safe ? Error(ErrorCode::cancelled, "the client is closed")
                                : Error(ErrorCode::not_sent, "the client is closed");
}

Result<std::uint32_t> session_timeout_ms(std::chrono::milliseconds timeout) {
    if (timeout.count() < 0 || timeout.count() > std::numeric_limits<std::uint32_t>::max()) {
        return make_error(ErrorCode::invalid_argument, "session timeout of {} ms is out of range",
                          timeout.count());
    }
    return static_cast<std::uint32_t>(timeout.count());
}

}  // namespace

std::string_view sdk_version() noexcept {
    return RIVET_SDK_VERSION;
}

Client::Client(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
Client::Client(Client&& other) noexcept = default;
Client& Client::operator=(Client&& other) noexcept {
    if (this != &other) {
        close();
        impl_ = std::move(other.impl_);
    }
    return *this;
}
Client::~Client() {
    close();
}

Result<Client> Client::connect(const ClientOptions& options) {
    RIVET_TRY(client::Core::validate(options));
    auto impl = std::make_unique<Impl>(options);
    RIVET_TRY(impl->core.connect());
    return Client(std::move(impl));
}

void Client::close() noexcept {
    if (impl_) {
        impl_->core.close();
    }
}

bool Client::closed() const noexcept {
    return !impl_ || impl_->core.closed();
}

ClientStats Client::stats() const {
    return impl_ ? impl_->core.stats() : ClientStats{};
}

Result<TopicInfo> Client::create_topic(std::string_view name, std::uint32_t partitions,
                                       const TopicSettings& settings, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    const protocol::CreateTopicRequest request{
        .name = std::string(name), .partitions = partitions, .config = client::to_wire(settings)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::TopicDescription created,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return client::from_wire(created);
}

Result<TopicInfo> Client::alter_topic_config(std::string_view name, const TopicSettings& settings,
                                             Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    const protocol::AlterTopicConfigRequest request{.name = std::string(name),
                                                    .config = client::to_wire(settings)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::TopicDescription altered,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return client::from_wire(altered);
}

Status Client::delete_topic(std::string_view name, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    const protocol::DeleteTopicRequest request{.name = std::string(name)};
    RIVET_TRY(client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return {};
}

Result<TopicInfo> Client::describe_topic(std::string_view name, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    const protocol::DescribeTopicRequest request{.name = std::string(name)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::TopicDescription described,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::safe));
    return client::from_wire(described);
}

Result<TopicPage> Client::list_topics(std::string_view prefix, std::string_view start_after,
                                      Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    const protocol::ListTopicsRequest request{.prefix = std::string(prefix),
                                              .start_after = std::string(start_after)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::ListTopicsResponse listed,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::safe));
    return client::from_wire(listed);
}

Result<PublishResult> Client::publish(std::string_view topic, std::uint32_t partition,
                                      std::span<const Record> records, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes batch,
                           client::encode_batch(records, system_clock().wall_time_ms()));
    const protocol::PublishRequest request{
        .topic = std::string(topic), .partition = partition, .batch = batch};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::PublishResponse published,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return client::from_wire(published);
}

Result<FetchResult> Client::fetch(std::string_view topic, std::uint32_t partition,
                                  std::uint64_t offset, const FetchOptions& options,
                                  Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    if (options.max_wait.count() < 0 || options.max_wait.count() > protocol::kMaxFetchWaitMs) {
        return make_error(ErrorCode::invalid_argument, "max_wait must be 0 to {} ms, not {}",
                          protocol::kMaxFetchWaitMs, options.max_wait.count());
    }
    const protocol::FetchRequest request{
        .topic = std::string(topic),
        .partition = partition,
        .offset = offset,
        .max_bytes = options.max_bytes,
        .max_wait_ms = static_cast<std::uint32_t>(options.max_wait.count())};
    RIVET_ASSIGN_OR_RETURN(Bytes body, client::encode_body(request));
    const Deadline deadline =
        impl_->deadline(timeout.value_or(impl_->core.options().request_timeout + options.max_wait));
    RIVET_ASSIGN_OR_RETURN(const client::Reply reply,
                           impl_->core.call(client::Request{.type = protocol::MessageType::fetch,
                                                            .body = std::move(body),
                                                            .deadline = deadline,
                                                            .retry = Retry::safe}));
    Result<protocol::FetchResponse> fetched = protocol::FetchResponse::decode(reply.body());
    if (!fetched.ok()) {
        return client::malformed_response(Retry::safe, fetched.error());
    }
    RIVET_ASSIGN_OR_RETURN(std::vector<Message> messages,
                           client::decode_messages(topic, partition, offset, fetched->batches));
    const std::uint64_t next = messages.empty() ? offset : messages.back().offset + 1;
    return FetchResult{.messages = std::move(messages),
                       .next_offset = next,
                       .log_start_offset = fetched->log_start_offset,
                       .high_watermark = fetched->high_watermark};
}

Result<PartitionOffsets> Client::list_offsets(std::string_view topic, std::uint32_t partition,
                                              OffsetQuery query, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    const protocol::ListOffsetsRequest request{
        .topic = std::string(topic),
        .partition = partition,
        .query = client::to_wire(query.kind()),
        .timestamp_ms = query.kind() == OffsetQuery::Kind::timestamp ? query.timestamp_ms() : 0};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::ListOffsetsResponse listed,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::safe));
    return client::from_wire(listed);
}

Result<GroupMembership> Client::join_group(std::string_view group, std::string_view member_id,
                                           std::span<const std::string> topics,
                                           std::chrono::milliseconds session_timeout,
                                           Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t lease, session_timeout_ms(session_timeout));
    const protocol::JoinGroupRequest request{.group = std::string(group),
                                             .member_id = std::string(member_id),
                                             .session_timeout_ms = lease,
                                             .topics = client::subscription_set(topics)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::JoinGroupResponse joined,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return client::from_wire(joined);
}

Status Client::heartbeat(std::string_view group, std::string_view member_id,
                         std::uint64_t generation, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    const protocol::HeartbeatRequest request{
        .group = std::string(group), .member_id = std::string(member_id), .generation = generation};
    RIVET_TRY(client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::safe));
    return {};
}

Status Client::commit_offsets(std::string_view group, std::string_view member_id,
                              std::uint64_t generation, std::span<const OffsetCommit> offsets,
                              Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    RIVET_ASSIGN_OR_RETURN(std::vector<protocol::CommitEntry> entries, client::commit_set(offsets));
    const protocol::CommitOffsetsRequest request{.group = std::string(group),
                                                 .member_id = std::string(member_id),
                                                 .generation = generation,
                                                 .entries = std::move(entries)};
    RIVET_TRY(client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return {};
}

Result<std::vector<CommittedOffset>> Client::fetch_committed_offsets(
    std::string_view group, std::span<const TopicPartition> partitions, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    const protocol::FetchCommittedOffsetsRequest request{
        .group = std::string(group), .partitions = client::partition_set(partitions)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::FetchCommittedOffsetsResponse committed,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::safe));
    return client::from_wire(committed);
}

Status Client::leave_group(std::string_view group, std::string_view member_id, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::once);
    }
    const protocol::LeaveGroupRequest request{.group = std::string(group),
                                              .member_id = std::string(member_id)};
    RIVET_TRY(client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::once));
    return {};
}

Result<GroupInfo> Client::describe_group(std::string_view group, Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    const protocol::DescribeGroupRequest request{.group = std::string(group)};
    RIVET_ASSIGN_OR_RETURN(
        const protocol::DescribeGroupResponse described,
        client::call_message(impl_->core, request, impl_->deadline(timeout), Retry::safe));
    return client::from_wire(group, described);
}

Result<ServerStatus> Client::server_status(Timeout timeout) {
    if (!impl_) {
        return closed_client(Retry::safe);
    }
    RIVET_ASSIGN_OR_RETURN(const protocol::ServerStatusResponse status,
                           client::call_message(impl_->core, protocol::ServerStatusRequest{},
                                                impl_->deadline(timeout), Retry::safe));
    return client::from_wire(status);
}

}  // namespace rivet
