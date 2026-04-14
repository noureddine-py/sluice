#pragma once

// rivet::Client: a connection to one rivetd and every request the protocol
// offers (docs/contracts/wire-protocol.md).
//
// Threading. A Client owns one background I/O thread, started by connect()
// and stopped and joined by close() or the destructor; it never detaches a
// thread. Every method is thread-safe. Calls block the calling thread until
// the answer arrives or the call's deadline passes; calls made concurrently
// from several threads are pipelined over the one connection, up to
// max_in_flight_requests at a time, and the rest wait in a bounded queue.
// No user code ever runs on the I/O thread.
//
// Deadlines. connect() is bounded by connect_timeout. Every other call takes
// an optional timeout, defaulting to request_timeout, which covers the whole
// call: waiting for a connection, queueing, the round trip and any automatic
// retry. A fetch's default timeout is request_timeout plus its max_wait.
//
// Failures (delivery.md section 6). Each failed call reports exactly one of:
//   * the server's error code (`rejected`): the server answered and made no
//     change. Surfaced as is; never retried automatically.
//   * not_sent: the request was never written to a connection (no connection
//     before the deadline, the queue was closed). Requests that change state
//     (publish, topic creation and deletion, joining, committing, leaving)
//     are retried automatically while they are unsent and the deadline has
//     not passed, and fail with not_sent when it does. Safe to retry.
//   * outcome_unknown: the request may have reached the server but no answer
//     came back (connection lost, deadline passed or client closed after it
//     was written). A state-changing request in this state is never re-sent
//     automatically: the application decides, and must tolerate a duplicate
//     if it retries. A publish the server answers with storage_failure is
//     also reported as outcome_unknown (the data may have reached the disk).
//   * Requests that change nothing (describe, list, fetch, list_offsets,
//     fetch_committed_offsets, heartbeat, server_status) are re-sent after a
//     lost connection until their deadline; they fail with timed_out when it
//     passes and with cancelled when the client closes.
// Local validation failures are invalid_argument (or record_too_large for a
// batch larger than the server accepts); the server never saw them.
//
// Reconnection. A lost connection is re-established on demand, when a
// request is waiting, with exponential backoff between attempts (from
// reconnect_backoff_initial doubling up to reconnect_backoff_max, each delay
// drawn uniformly from its upper half). Requests waiting meanwhile keep
// their deadlines.
//
// Shutdown. close() fails every outstanding call at once (not_sent,
// outcome_unknown or cancelled as above, with the message "client closed"),
// closes the connection and joins the I/O thread. Later calls fail with
// not_sent or cancelled without blocking.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>
#include <rivet/types.hpp>

namespace rivet {

// A per-call time limit; empty means ClientOptions::request_timeout.
using Timeout = std::optional<std::chrono::milliseconds>;

// TLS for the connection (docs/security/threat-model.md): TLS 1.2 or later,
// and the server's certificate must chain to a trusted authority and match
// the expected name. There is no way to turn verification off.
struct TlsOptions {
    bool enabled = false;
    // Trusted certificate authorities, PEM; empty means the system's store.
    std::string ca_file{};
    // The name the certificate must match, a DNS name or an IP address;
    // empty means ClientOptions::host. Sent as SNI when it is a DNS name.
    std::string server_name{};
};

struct ClientOptions {
    std::string host = "127.0.0.1";
    std::uint16_t port = 7480;
    // Sent in Hello for the server's logs: at most 64 printable ASCII bytes.
    std::string client_name = "rivet-cpp";
    // When set, the client authenticates every connection with the `token`
    // mechanism. The token is never logged or put in an error message.
    std::optional<std::string> token{};
    TlsOptions tls{};

    // Bounds connect(): TCP connection, Hello and authentication, including
    // retries. Also bounds each background reconnection attempt.
    std::chrono::milliseconds connect_timeout{5'000};
    // The default limit for every other call.
    std::chrono::milliseconds request_timeout{30'000};
    std::chrono::milliseconds reconnect_backoff_initial{50};
    std::chrono::milliseconds reconnect_backoff_max{5'000};

    // Requests written and awaiting an answer, at most. The server's own
    // limit (from Hello) applies when it is lower.
    std::uint32_t max_in_flight_requests = 32;
    // Requests accepted and not yet answered (in flight plus queued), and the
    // bytes of their bodies. A call beyond either limit fails at once with
    // resource_exhausted; nothing was sent.
    std::size_t max_pending_requests = 1024;
    std::size_t max_pending_bytes = 64U << 20U;
    // The largest response payload accepted, advertised in Hello: 64 KiB to
    // 64 MiB. Bounds the data one fetch can return.
    std::uint32_t max_response_bytes = 16U << 20U;
};

// A snapshot for monitoring and tests.
struct ClientStats {
    bool connected = false;
    // Accepted and not yet completed (queued plus in flight).
    std::size_t pending_requests = 0;
    // Written or being written and not yet answered, including requests whose
    // caller has already given up (their answers are discarded on arrival).
    std::size_t in_flight_requests = 0;
    // The in-flight limit on the current connection; 0 while disconnected.
    std::uint32_t max_in_flight_requests = 0;
    // Completed handshakes, and attempts that failed, since connect().
    std::uint64_t connections = 0;
    std::uint64_t connect_failures = 0;
};

class Client {
  public:
    // Connects (TCP, the TLS handshake when enabled, Hello, and Authenticate
    // when a token is set), retrying with backoff until connect_timeout.
    // Fails with invalid_argument for bad options (including a CA file that
    // cannot be loaded), unauthenticated when the server's certificate is not
    // accepted, protocol_error when the TLS handshake fails otherwise (for
    // example against a plaintext port), or the error the server answered
    // the handshake with (for example unauthenticated or
    // unsupported_version). Certificate and handshake failures are not
    // retried. When connect_timeout passes first, the failure says what the
    // attempts found out: unavailable, with the latest failure, when
    // attempts failed (connection refused, address not resolved, connection
    // dropped), also when the deadline then cut off a later attempt before
    // it reached the server; timed_out when it cut off the first attempt,
    // with nothing answered, or an attempt whose TCP connection was accepted
    // but whose handshake did not complete (a server that does not answer).
    [[nodiscard]] static Result<Client> connect(const ClientOptions& options);

    Client(Client&& other) noexcept;
    Client& operator=(Client&& other) noexcept;
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;
    // Calls close().
    ~Client();

    // Idempotent. Fails every outstanding call and joins the I/O thread. A
    // moved-from Client behaves as a closed one.
    void close() noexcept;
    [[nodiscard]] bool closed() const noexcept;

    // ---- Topics ----
    [[nodiscard]] Result<TopicInfo> create_topic(std::string_view name, std::uint32_t partitions,
                                                 const TopicSettings& settings = {},
                                                 Timeout timeout = {});
    [[nodiscard]] Status delete_topic(std::string_view name, Timeout timeout = {});
    // Changes retention_ms, retention_bytes, segment_ms and max_batch_bytes;
    // fields left empty keep their values. durability and segment_bytes are
    // fixed at creation (invalid_argument if `settings` changes them), and a
    // request that changes nothing is invalid_argument too.
    [[nodiscard]] Result<TopicInfo> alter_topic_config(std::string_view name,
                                                       const TopicSettings& settings,
                                                       Timeout timeout = {});
    [[nodiscard]] Result<TopicInfo> describe_topic(std::string_view name, Timeout timeout = {});
    // One page of names starting with `prefix` and sorting after
    // `start_after` (either may be empty).
    [[nodiscard]] Result<TopicPage> list_topics(std::string_view prefix = {},
                                                std::string_view start_after = {},
                                                Timeout timeout = {});

    // ---- Data ----
    // Publishes `records` as one atomic batch to one partition. Requests to
    // one partition from one Client are appended in the order they are
    // issued, while the connection lasts (delivery.md section 2).
    [[nodiscard]] Result<PublishResult> publish(std::string_view topic, std::uint32_t partition,
                                                std::span<const Record> records,
                                                Timeout timeout = {});
    // Reads from `offset`. offset_out_of_range when it is outside
    // [log start offset, high watermark].
    [[nodiscard]] Result<FetchResult> fetch(std::string_view topic, std::uint32_t partition,
                                            std::uint64_t offset, const FetchOptions& options = {},
                                            Timeout timeout = {});
    [[nodiscard]] Result<PartitionOffsets> list_offsets(std::string_view topic,
                                                        std::uint32_t partition, OffsetQuery query,
                                                        Timeout timeout = {});

    // ---- Consumer groups (consumer-groups.md); rivet::Consumer wraps these ----
    // An empty member_id joins as a new member.
    [[nodiscard]] Result<GroupMembership> join_group(std::string_view group,
                                                     std::string_view member_id,
                                                     std::span<const std::string> topics,
                                                     std::chrono::milliseconds session_timeout,
                                                     Timeout timeout = {});
    [[nodiscard]] Status heartbeat(std::string_view group, std::string_view member_id,
                                   std::uint64_t generation, Timeout timeout = {});
    // Each offset is the next offset to read. An empty member_id with
    // generation 0 sets positions of a group that has no members.
    [[nodiscard]] Status commit_offsets(std::string_view group, std::string_view member_id,
                                        std::uint64_t generation,
                                        std::span<const OffsetCommit> offsets,
                                        Timeout timeout = {});
    // An empty `partitions` asks for every position the group has committed.
    [[nodiscard]] Result<std::vector<CommittedOffset>> fetch_committed_offsets(
        std::string_view group, std::span<const TopicPartition> partitions, Timeout timeout = {});
    [[nodiscard]] Status leave_group(std::string_view group, std::string_view member_id,
                                     Timeout timeout = {});
    // Members, generation, assignment and committed positions with their
    // lag. not_found if the group has neither members nor committed
    // positions. Positions of topics the principal may not describe are left
    // out.
    [[nodiscard]] Result<GroupInfo> describe_group(std::string_view group, Timeout timeout = {});

    // ---- Server ----
    [[nodiscard]] Result<ServerStatus> server_status(Timeout timeout = {});

    [[nodiscard]] ClientStats stats() const;

    class Impl;

  private:
    explicit Client(std::unique_ptr<Impl> impl) noexcept;

    std::unique_ptr<Impl> impl_;
};

// The SDK's version, e.g. "0.1.0".
[[nodiscard]] std::string_view sdk_version() noexcept;

}  // namespace rivet
