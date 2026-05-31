#pragma once

// Turns decoded requests into broker calls and broker results into response
// payloads (docs/contracts/wire-protocol.md section 12).
//
// The session decodes each request in arrival order (decode()) and runs it in
// its own coroutine (execute()). Hello and Authenticate are session state and
// never reach the dispatcher.
//
// Quotas are applied here, after authorization, so a request is charged
// only for what its principal may do (quotas.hpp).
//
// Thread-safety: one Dispatcher serves every session; it holds no mutable
// state of its own (the quota manager guards its own). execute() may run
// concurrently on many strands.

#include <cstdint>
#include <map>
#include <memory>
#include <string_view>
#include <variant>

#include <asio/awaitable.hpp>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "base/clock.hpp"
#include "broker/broker.hpp"
#include "observability/metrics.hpp"
#include "protocol/envelope.hpp"
#include "protocol/frame.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/partition_messages.hpp"
#include "protocol/producer_messages.hpp"
#include "protocol/status_messages.hpp"
#include "protocol/topic_messages.hpp"
#include "server/access_control.hpp"
#include "server/audit.hpp"
#include "server/quotas.hpp"
#include "server/server_config.hpp"

namespace rivet::server {

inline constexpr std::string_view kServerVersion = "rivetd 0.1.0";

using Request =
    std::variant<protocol::CreateTopicRequest, protocol::AlterTopicConfigRequest,
                 protocol::CreatePartitionsRequest, protocol::DeleteTopicRequest,
                 protocol::DescribeTopicRequest, protocol::ListTopicsRequest,
                 protocol::PublishRequest, protocol::FetchRequest, protocol::ListOffsetsRequest,
                 protocol::InitProducerRequest, protocol::JoinGroupRequest,
                 protocol::HeartbeatRequest, protocol::CommitOffsetsRequest,
                 protocol::FetchCommittedOffsetsRequest, protocol::LeaveGroupRequest,
                 protocol::DescribeGroupRequest, protocol::ServerStatusRequest>;

struct RequestContext {
    Principal principal;
    std::string_view peer{};  // the client's address, for the audit log
    // The receive limit the client advertised in Hello. Every response
    // payload must fit it.
    std::uint32_t client_max_payload = 0;
};

// The payload of a successful response: the ok envelope, then the body.
template <typename Body>
[[nodiscard]] Bytes ok_payload(const Body& body);
// The payload of a failed response or a Goodbye.
[[nodiscard]] Bytes error_payload(const Error& error);

// What a Fetch response adds to its batches: envelope, offsets and the
// batches' length prefix. The broker is asked for at most the client's
// receive limit minus this.
inline constexpr std::uint32_t kFetchResponseOverhead = 4 + 8 + 8 + 4;

class Dispatcher {
  public:
    // Writes rivet_request_seconds{request}: how long each served request
    // took in the dispatcher, from its permission check to its response
    // payload. A Fetch includes its long-poll wait.
    void collect_metrics(obs::MetricsWriter& out) const;

    // `audit` may be null: nothing is audited.
    Dispatcher(broker::Broker& broker, const ServerConfig& config, const Authorizer& authorizer,
               QuotaManager& quotas, AuditSink* audit = nullptr);

    // Whether `type` is a request the dispatcher runs. Hello and Authenticate
    // are handled by the session; Goodbye is never a request.
    [[nodiscard]] static bool serves(protocol::MessageType type) noexcept;

    // The resource a request names, as the audit log writes it ("topic:orders",
    // "group:billing", "cluster"), from the first permission it needs; empty
    // if it needs none.
    [[nodiscard]] static std::string resource_of(const Request& request);

    // Decodes the body of a served request; protocol_error if malformed.
    // Views in the result (a Publish batch) alias `body`.
    [[nodiscard]] static Result<Request> decode(protocol::MessageType type, ByteSpan body);

    // Runs a request and returns its response payload. Failures become error
    // envelopes; only allocation failure throws. `payload` is the frame
    // payload `request` was decoded from and must stay alive until the call
    // completes; a Publish moves its batch out of it, invalidating the
    // request's views.
    [[nodiscard]] asio::awaitable<Bytes> execute(Request& request, Bytes& payload,
                                                 const RequestContext& context);

  private:
    // A Fetch response together with the batches it views.
    struct FetchReply {
        broker::FetchResult result;

        [[nodiscard]] protocol::FetchResponse view() const {
            return {.log_start_offset = result.log_start_offset,
                    .high_watermark = result.high_watermark,
                    .batches = result.batches};
        }
        [[nodiscard]] Status validate() const { return view().validate(); }
        void encode(ByteWriter& out) const { view().encode(out); }
    };

    template <typename Message>
    [[nodiscard]] asio::awaitable<Bytes> run(Message& request, Bytes& payload,
                                             const RequestContext& context);
    // Publish and Fetch admission; an error is the request's answer.
    [[nodiscard]] asio::awaitable<Status> admit(const protocol::PublishRequest& r,
                                                const Bytes& payload,
                                                const RequestContext& context);
    [[nodiscard]] asio::awaitable<Status> admit(protocol::FetchRequest& r,
                                                const RequestContext& context);

    asio::awaitable<Result<protocol::TopicDescription>> handle(protocol::CreateTopicRequest& r,
                                                               Bytes& payload,
                                                               const RequestContext& context);
    asio::awaitable<Result<protocol::EmptyResponse>> handle(protocol::DeleteTopicRequest& r,
                                                            Bytes& payload,
                                                            const RequestContext& context);
    asio::awaitable<Result<protocol::TopicDescription>> handle(protocol::CreatePartitionsRequest& r,
                                                               Bytes& payload,
                                                               const RequestContext& context);
    asio::awaitable<Result<protocol::TopicDescription>> handle(protocol::AlterTopicConfigRequest& r,
                                                               Bytes& payload,
                                                               const RequestContext& context);
    asio::awaitable<Result<protocol::TopicDescription>> handle(protocol::DescribeTopicRequest& r,
                                                               Bytes& payload,
                                                               const RequestContext& context);
    asio::awaitable<Result<protocol::ListTopicsResponse>> handle(protocol::ListTopicsRequest& r,
                                                                 Bytes& payload,
                                                                 const RequestContext& context);
    asio::awaitable<Result<protocol::PublishResponse>> handle(protocol::PublishRequest& r,
                                                              Bytes& payload,
                                                              const RequestContext& context);
    asio::awaitable<Result<FetchReply>> handle(protocol::FetchRequest& r, Bytes& payload,
                                               const RequestContext& context);
    asio::awaitable<Result<protocol::ListOffsetsResponse>> handle(protocol::ListOffsetsRequest& r,
                                                                  Bytes& payload,
                                                                  const RequestContext& context);
    asio::awaitable<Result<protocol::InitProducerResponse>> handle(protocol::InitProducerRequest& r,
                                                                   Bytes& payload,
                                                                   const RequestContext& context);
    asio::awaitable<Result<protocol::JoinGroupResponse>> handle(protocol::JoinGroupRequest& r,
                                                                Bytes& payload,
                                                                const RequestContext& context);
    asio::awaitable<Result<protocol::EmptyResponse>> handle(protocol::HeartbeatRequest& r,
                                                            Bytes& payload,
                                                            const RequestContext& context);
    asio::awaitable<Result<protocol::EmptyResponse>> handle(protocol::CommitOffsetsRequest& r,
                                                            Bytes& payload,
                                                            const RequestContext& context);
    asio::awaitable<Result<protocol::FetchCommittedOffsetsResponse>> handle(
        protocol::FetchCommittedOffsetsRequest& r, Bytes& payload, const RequestContext& context);
    asio::awaitable<Result<protocol::DescribeGroupResponse>> handle(
        protocol::DescribeGroupRequest& r, Bytes& payload, const RequestContext& context);
    asio::awaitable<Result<protocol::EmptyResponse>> handle(protocol::LeaveGroupRequest& r,
                                                            Bytes& payload,
                                                            const RequestContext& context);
    asio::awaitable<Result<protocol::ServerStatusResponse>> handle(protocol::ServerStatusRequest& r,
                                                                   Bytes& payload,
                                                                   const RequestContext& context);

    broker::Broker& broker_;
    const ServerConfig& config_;
    const Authorizer& authorizer_;
    QuotaManager& quotas_;
    AuditSink* audit_;
    MonoTime started_;
    // One per served request type, created at construction and never
    // changed, so recording needs no lock.
    std::map<protocol::MessageType, std::unique_ptr<obs::Histogram>> request_seconds_;
};

template <typename Body>
Bytes ok_payload(const Body& body) {
    Bytes out;
    ByteWriter w(out);
    protocol::encode_ok_envelope(w);
    body.encode(w);
    return out;
}

}  // namespace rivet::server
