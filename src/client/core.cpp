#include "client/core.hpp"

#include <algorithm>
#include <exception>
#include <format>
#include <future>
#include <limits>
#include <string>
#include <utility>

#include <asio/buffer.hpp>
#include <asio/co_spawn.hpp>
#include <asio/connect.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/ssl/error.hpp>
#include <asio/ssl/stream.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include "base/assert.hpp"
#include "base/try.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/envelope.hpp"
#include "protocol/hello.hpp"
#include "security/tls.hpp"

namespace rivet::client {
namespace {

using protocol::MessageType;

constexpr std::size_t kReadChunk = 64U << 10U;
// A write gathers queued requests up to about this many bytes, so one large
// queue does not delay the first answers.
constexpr std::size_t kMaxWriteBytes = 1U << 20U;
constexpr std::size_t kMaxHostSize = 255;

// Handshake answers that another attempt would only repeat.
bool is_fatal(ErrorCode code) noexcept {
    return code != ErrorCode::unavailable && code != ErrorCode::timed_out
           && code != ErrorCode::connection_lost;
}

// What an aborted connection attempt fails with. The caller reports it as a
// timeout or as the client closing, whichever aborted it.
Error attempt_aborted() {
    return Error(ErrorCode::cancelled, "the connection attempt was aborted");
}

// A certificate the client does not accept is a definite answer, and so is
// a peer that does not speak TLS; neither is retried. Anything else (the
// connection dropped mid-handshake) may be transient.
Error tls_handshake_error(const asio::error_code& ec, std::string_view where) {
    if (ec.category() == asio::error::get_ssl_category()) {
        if (ERR_GET_REASON(static_cast<unsigned long>(ec.value()))
            == SSL_R_CERTIFICATE_VERIFY_FAILED) {
            return make_error(ErrorCode::unauthenticated,
                              "the TLS certificate of {} was not accepted: {}", where,
                              ec.message());
        }
        return make_error(ErrorCode::protocol_error, "TLS handshake with {} failed: {}", where,
                          ec.message());
    }
    return make_error(ErrorCode::unavailable, "TLS handshake with {} failed: {}", where,
                      ec.message());
}

Error too_large(MessageType type, std::size_t size, std::uint32_t limit) {
    return make_error(
        type == MessageType::publish ? ErrorCode::record_too_large : ErrorCode::resource_exhausted,
        "the request is {} bytes; the server accepts at most {}", size, limit);
}

// The server's error, except where delivery.md section 6 makes the outcome
// unknown: a batch the server accepted and then failed to make durable.
Error server_error(MessageType type, const Error& error) {
    if (type == MessageType::publish
        && (error.code() == ErrorCode::storage_failure
            || error.code() == ErrorCode::unknown_producer)) {
        return make_error(ErrorCode::outcome_unknown,
                          "the server answered {} after accepting the batch; it may have "
                          "been stored",
                          error.to_string());
    }
    return error;
}

}  // namespace

struct Core::Op {
    Op(asio::io_context& io, Request request, Completion completion)
        : type(request.type),
          body(std::move(request.body)),
          body_size(body.size()),
          deadline(request.deadline),
          retry(request.retry),
          done(std::move(completion)),
          timer(io) {}

    MessageType type;
    Bytes body;  // empty while being written, and once sent unless retry-safe
    std::size_t body_size;
    Deadline deadline;
    Retry retry;
    Completion done;
    asio::steady_timer timer;  // the deadline
    Phase phase = Phase::queued;
    bool written = false;  // some of it may have reached a server
};

struct Core::Connection {
    Connection(asio::io_context& io, asio::ssl::context* tls_context, std::uint32_t number)
        : socket(io), resolver(io), timer(io), stall(io), read_buffer(kReadChunk), attempt(number) {
        if (tls_context != nullptr) {
            tls = std::make_unique<asio::ssl::stream<asio::ip::tcp::socket>>(io, *tls_context);
        }
    }

    // The TCP socket under the connection, whether or not TLS runs over it.
    [[nodiscard]] asio::ip::tcp::socket& tcp() noexcept { return tls ? tls->next_layer() : socket; }

    // Reads and writes go through TLS when it is on. Both accept any
    // completion token; one operation of each kind may be outstanding.
    template <typename Buffers, typename Token>
    auto read_some(const Buffers& buffers, Token token) {
        if (tls) {
            return tls->async_read_some(buffers, std::move(token));
        }
        return socket.async_read_some(buffers, std::move(token));
    }
    template <typename Buffers, typename Token>
    auto write(const Buffers& buffers, Token token) {
        if (tls) {
            return asio::async_write(*tls, buffers, std::move(token));
        }
        return asio::async_write(socket, buffers, std::move(token));
    }

    asio::ip::tcp::socket socket;  // plaintext only; TLS owns its own socket
    std::unique_ptr<asio::ssl::stream<asio::ip::tcp::socket>> tls;
    asio::ip::tcp::resolver resolver;
    asio::steady_timer timer;  // bounds the handshake
    asio::steady_timer stall;  // the step hook's wait
    protocol::FrameDecoder decoder{protocol::kHandshakePayloadLimit};
    Bytes read_buffer;
    ByteSpan pending{};  // received and not yet decoded; aliases read_buffer
    std::uint64_t next_correlation_id = 1;
    // Correlation id -> request sequence. An id whose request is gone was
    // abandoned by its caller; its answer is discarded when it arrives.
    std::map<std::uint64_t, std::uint64_t> in_flight;
    std::uint32_t peer_max_payload = protocol::kHandshakePayloadLimit;
    std::uint32_t max_in_flight = 1;
    const std::uint32_t attempt;  // numbers the attempts of one core, from 1
    ConnectStep step = ConnectStep::resolving;
    bool open = false;  // handshake complete, not torn down
    bool dead = false;
    bool writing = false;
    bool aborted = false;  // the handshake was ended from outside
    bool handshake_expired = false;
    std::optional<Error> cause;  // why it was torn down
};

struct Core::WriteEntry {
    std::uint64_t seq = 0;
    Bytes header;
    Bytes body;
};

Error malformed_response(Retry retry, const Error& error) {
    if (retry == Retry::safe) {
        return make_error(ErrorCode::protocol_error, "malformed response: {}", error.message());
    }
    return make_error(ErrorCode::outcome_unknown,
                      "the server answered but its response could not be decoded: {}",
                      error.message());
}

std::string_view describe(ConnectStep step) noexcept {
    switch (step) {
        case ConnectStep::resolving:
            return "resolving the server address";
        case ConnectStep::connecting:
            return "connecting";
        case ConnectStep::tls_handshake:
            return "performing the TLS handshake";
        case ConnectStep::hello:
            return "waiting for the Hello response";
        case ConnectStep::authenticating:
            return "authenticating";
    }
    return "connecting";
}

Status Core::validate(const ClientOptions& options) {
    const auto bad = [](std::string_view what) {
        return Error(ErrorCode::invalid_argument, std::string(what));
    };
    if (options.host.empty() || options.host.size() > kMaxHostSize) {
        return bad("host must be 1 to 255 bytes");
    }
    if (Status hello = protocol::HelloRequest{.versions = protocol::kSupportedProtocolVersions,
                                              .max_payload_size = options.max_response_bytes,
                                              .client_name = options.client_name}
                           .validate();
        !hello.ok()) {
        return with_context(hello.error(), "client options");
    }
    if (options.token) {
        if (options.token->empty() || options.token->size() > protocol::kMaxCredentialSize) {
            return make_error(ErrorCode::invalid_argument, "token must be 1 to {} bytes",
                              protocol::kMaxCredentialSize);
        }
    }
    if (!options.tls.enabled
        && (!options.tls.ca_file.empty() || !options.tls.server_name.empty())) {
        return bad(
            "tls.ca_file and tls.server_name need tls.enabled; refusing to connect in "
            "plaintext");
    }
    if (options.connect_timeout <= std::chrono::milliseconds::zero()
        || options.request_timeout <= std::chrono::milliseconds::zero()) {
        return bad("connect_timeout and request_timeout must be positive");
    }
    if (options.reconnect_backoff_initial <= std::chrono::milliseconds::zero()
        || options.reconnect_backoff_max < options.reconnect_backoff_initial) {
        return bad("reconnect backoff needs 0 < initial <= max");
    }
    if (options.max_in_flight_requests == 0 || options.max_pending_requests == 0
        || options.max_pending_bytes == 0) {
        return bad(
            "max_in_flight_requests, max_pending_requests and max_pending_bytes must be "
            "positive");
    }
    return {};
}

Core::Core(ClientOptions options, ConnectStepHook step_hook)
    : options_(std::move(options)),
      backoff_(options_.reconnect_backoff_initial, options_.reconnect_backoff_max),
      step_hook_(std::move(step_hook)),
      work_(asio::make_work_guard(io_)),
      backoff_timer_(io_),
      rng_(std::random_device{}()) {
    thread_ = std::thread([this] { run_io(); });
    io_thread_id_ = thread_.get_id();
}

Core::~Core() {
    close();
}

void Core::run_io() noexcept {
    // Handlers report failures as Results; only allocation failure throws,
    // and the client cannot keep its guarantees after it.
    try {
        io_.run();
    } catch (const std::exception& e) {
        detail::assertion_failed("client I/O thread", e.what(), __FILE__, __LINE__);
    } catch (...) {
        detail::assertion_failed("client I/O thread", "unknown exception", __FILE__, __LINE__);
    }
}

void Core::spawn(asio::awaitable<void> coroutine) {
    asio::co_spawn(io_, std::move(coroutine), [](const std::exception_ptr& error) {
        if (error) {
            std::rethrow_exception(error);  // reaches run_io()
        }
    });
}

bool Core::on_io_thread() const noexcept {
    return std::this_thread::get_id() == io_thread_id_;
}

Status Core::connect() {
    RIVET_ASSERT(!on_io_thread(), "Core::connect() would block the I/O thread");
    if (options_.tls.enabled && !tls_context_) {
        // Built before any connection attempt; the I/O thread only reads it.
        RIVET_ASSIGN_OR_RETURN(tls_context_,
                               security::make_client_tls_context(options_.tls.ca_file));
    }
    auto promise = std::make_shared<std::promise<Status>>();
    std::future<Status> future = promise->get_future();
    const Deadline deadline = Deadline::after(options_.connect_timeout);
    if (!post([this, deadline, promise] {
            spawn(initial_connect(
                deadline, [promise](Status status) { promise->set_value(std::move(status)); }));
        })) {
        return Error(ErrorCode::cancelled, "the client is closed");
    }
    return future.get();
}

void Core::submit(Request request, Completion done) {
    {
        std::scoped_lock lock(mu_);
        if (!closing_) {
            asio::post(io_, [this, request = std::move(request), done = std::move(done)]() mutable {
                accept(std::move(request), std::move(done));
            });
            return;
        }
    }
    done(request.retry == Retry::safe ? Error(ErrorCode::cancelled, "the client is closed")
                                      : Error(ErrorCode::not_sent, "the client is closed"));
}

Result<Reply> Core::call(Request request) {
    RIVET_ASSERT(!on_io_thread(), "a blocking call on the client I/O thread would deadlock");
    auto promise = std::make_shared<std::promise<Result<Reply>>>();
    std::future<Result<Reply>> future = promise->get_future();
    submit(std::move(request),
           [promise](Result<Reply> result) { promise->set_value(std::move(result)); });
    return future.get();
}

bool Core::post(std::function<void()> fn) {
    std::scoped_lock lock(mu_);
    if (closing_) {
        return false;
    }
    asio::post(io_, std::move(fn));
    return true;
}

void Core::on_shutdown(std::function<void()> hook) {
    shutdown_hooks_.push_back(std::move(hook));
}

void Core::close() noexcept {
    RIVET_ASSERT(!on_io_thread(), "Core::close() cannot join its own thread");
    bool first = false;
    {
        std::scoped_lock lock(mu_);
        if (!closing_) {
            closing_ = true;
            first = true;
        }
    }
    if (first) {
        asio::post(io_, [this] { shutdown_io(); });
    }
    std::scoped_lock join(join_mu_);
    if (thread_.joinable()) {
        thread_.join();
    }
    closed_.store(true);
}

bool Core::closed() const noexcept {
    std::scoped_lock lock(mu_);
    return closing_;
}

ClientStats Core::stats() const noexcept {
    return ClientStats{
        .connected = connected_.load(std::memory_order_relaxed),
        .pending_requests = stat_pending_.load(std::memory_order_relaxed),
        .in_flight_requests = stat_in_flight_.load(std::memory_order_relaxed),
        .max_in_flight_requests = stat_max_in_flight_.load(std::memory_order_relaxed),
        .connections = stat_connections_.load(std::memory_order_relaxed),
        .connect_failures = stat_connect_failures_.load(std::memory_order_relaxed)};
}

void Core::update_stats() noexcept {
    const bool open = conn_ && conn_->open;
    connected_.store(open, std::memory_order_relaxed);
    stat_pending_.store(ops_.size(), std::memory_order_relaxed);
    stat_in_flight_.store(conn_ ? conn_->in_flight.size() : 0, std::memory_order_relaxed);
    stat_max_in_flight_.store(open ? conn_->max_in_flight : 0, std::memory_order_relaxed);
}

// ---- Requests (I/O thread) ----

void Core::accept(Request request, Completion done) {
    auto op = std::make_unique<Op>(io_, std::move(request), std::move(done));
    const auto reject = [&op](Error error) {
        Completion completion = std::move(op->done);
        op.reset();
        completion(std::move(error));
    };
    if (shutting_down_) {
        reject(closed_error(*op));
        return;
    }
    if (ops_.size() >= options_.max_pending_requests) {
        reject(make_error(ErrorCode::resource_exhausted,
                          "{} requests are already pending (max_pending_requests); nothing was "
                          "sent",
                          ops_.size()));
        return;
    }
    if (pending_bytes_ + op->body_size > options_.max_pending_bytes) {
        reject(make_error(ErrorCode::resource_exhausted,
                          "{} request bytes are already pending and this request adds {} "
                          "(max_pending_bytes {}); nothing was sent",
                          pending_bytes_, op->body_size, options_.max_pending_bytes));
        return;
    }
    if (const std::uint32_t limit = peer_max_payload(); limit != 0 && op->body_size > limit) {
        reject(too_large(op->type, op->body_size, limit));
        return;
    }
    if (op->deadline.expired()) {
        reject(deadline_error(*op));
        return;
    }
    const std::uint64_t seq = next_seq_++;
    if (!op->deadline.is_never()) {
        op->timer.expires_at(op->deadline.time_point());
        op->timer.async_wait([this, seq](const asio::error_code& ec) {
            if (!ec) {
                expire(seq);
            }
        });
    }
    pending_bytes_ += op->body_size;
    queue_.insert(seq);
    ops_.emplace(seq, std::move(op));
    update_stats();
    pump();
    ensure_connection();
}

void Core::finish(std::uint64_t seq, Result<Reply> result) {
    const auto it = ops_.find(seq);
    if (it == ops_.end()) {
        return;
    }
    std::unique_ptr<Op> op = std::move(it->second);
    ops_.erase(it);
    queue_.erase(seq);
    pending_bytes_ -= op->body_size;
    op->timer.cancel();
    Completion done = std::move(op->done);
    op.reset();
    update_stats();
    done(std::move(result));
}

void Core::expire(std::uint64_t seq) {
    const auto it = ops_.find(seq);
    if (it != ops_.end()) {
        finish(seq, deadline_error(*it->second));
    }
}

std::string Core::connection_state() const {
    if (conn_ && conn_->open) {
        return {};
    }
    std::string state = std::format("; not connected to {}:{}", options_.host, options_.port);
    if (last_error_) {
        state += " (";
        state += last_error_->to_string();
        state += ")";
    }
    return state;
}

Error Core::deadline_error(const Op& op) const {
    if (op.retry == Retry::safe) {
        return Error(ErrorCode::timed_out, "no answer within the deadline" + connection_state());
    }
    if (op.phase == Phase::queued && !op.written) {
        return Error(ErrorCode::not_sent,
                     "the deadline passed before the request was sent" + connection_state());
    }
    return Error(ErrorCode::outcome_unknown,
                 "the deadline passed after the request was sent and before an answer arrived");
}

Error Core::closed_error(const Op& op) const {
    if (op.retry == Retry::safe) {
        return Error(ErrorCode::cancelled, "the client was closed");
    }
    if (op.phase == Phase::queued && !op.written) {
        return Error(ErrorCode::not_sent, "the client was closed before the request was sent");
    }
    return Error(ErrorCode::outcome_unknown,
                 "the client was closed after the request was sent and before an answer arrived");
}

void Core::pump() {
    const std::shared_ptr<Connection> conn = conn_;
    if (!conn || !conn->open || conn->writing) {
        return;
    }
    std::vector<WriteEntry> batch;
    std::size_t batch_bytes = 0;
    while (!queue_.empty() && conn->in_flight.size() < conn->max_in_flight
           && batch_bytes < kMaxWriteBytes) {
        const std::uint64_t seq = *queue_.begin();
        queue_.erase(queue_.begin());
        const auto it = ops_.find(seq);
        RIVET_ASSERT(it != ops_.end(), "queued requests are live");
        Op& op = *it->second;
        if (op.body.size() > conn->peer_max_payload) {
            finish(seq, too_large(op.type, op.body.size(), conn->peer_max_payload));
            continue;
        }
        const std::uint64_t correlation_id = conn->next_correlation_id++;
        Bytes header;
        header.reserve(protocol::kFrameHeaderSize);
        ByteWriter out(header);
        const Status encoded = protocol::encode_frame_header(
            protocol::FrameHeader{.type = op.type,
                                  .flags = {},
                                  .payload_size = static_cast<std::uint32_t>(op.body.size()),
                                  .correlation_id = correlation_id},
            out);
        RIVET_ASSERT(encoded.ok(), "a body within the peer's limit has a valid frame header");
        conn->in_flight.emplace(correlation_id, seq);
        op.phase = Phase::writing;
        batch_bytes += header.size() + op.body.size();
        batch.push_back(WriteEntry{
            .seq = seq, .header = std::move(header), .body = std::exchange(op.body, {})});
    }
    if (batch.empty()) {
        update_stats();
        return;
    }
    // The entries own the bytes being written until the write completes.
    auto entries = std::make_shared<std::vector<WriteEntry>>(std::move(batch));
    std::vector<asio::const_buffer> buffers;
    buffers.reserve(2 * entries->size());
    for (const WriteEntry& e : *entries) {
        buffers.emplace_back(e.header.data(), e.header.size());
        if (!e.body.empty()) {
            buffers.emplace_back(e.body.data(), e.body.size());
        }
    }
    conn->writing = true;
    update_stats();
    conn->write(buffers, [this, conn, entries](const asio::error_code& ec, std::size_t written) {
        on_written(conn, *entries, ec, written);
    });
}

void Core::on_written(const std::shared_ptr<Connection>& conn, std::vector<WriteEntry>& entries,
                      const asio::error_code& ec, std::size_t written) {
    conn->writing = false;
    if (!ec && !conn->dead) {
        for (WriteEntry& e : entries) {
            const auto it = ops_.find(e.seq);
            if (it == ops_.end() || it->second->phase != Phase::writing) {
                continue;  // answered or abandoned already
            }
            Op& op = *it->second;
            op.phase = Phase::sent;
            op.written = true;
            if (resendable(op.retry)) {
                op.body = std::move(e.body);  // kept for a resend after a lost connection
            }
        }
        pump();
        return;
    }
    // The connection failed, or was torn down, while these frames were being
    // written. A frame that starts before the point the write reached may
    // have arrived; one that starts after it certainly did not.
    const Error cause =
        ec ? make_error(ErrorCode::connection_lost, "write failed: {}", ec.message())
           : conn->cause.value_or(Error(ErrorCode::connection_lost, "connection closed"));
    const std::size_t reached = ec ? written : std::numeric_limits<std::size_t>::max();
    std::size_t offset = 0;
    for (WriteEntry& e : entries) {
        const bool maybe_received = offset < reached;
        offset += e.header.size() + e.body.size();
        const auto it = ops_.find(e.seq);
        if (it == ops_.end() || it->second->phase != Phase::writing) {
            continue;
        }
        Op& op = *it->second;
        if (maybe_received && op.retry == Retry::once) {
            finish(e.seq, Error(ErrorCode::outcome_unknown,
                                "the connection was lost while the request was being sent ("
                                    + cause.to_string() + ")"));
            continue;
        }
        op.phase = Phase::queued;
        op.written = op.written || maybe_received;
        op.body = std::move(e.body);
        queue_.insert(e.seq);
    }
    if (!conn->dead) {
        teardown(conn, cause);
    } else {
        update_stats();
        ensure_connection();
    }
}

void Core::on_frame(const std::shared_ptr<Connection>& conn, protocol::Frame frame) {
    const protocol::FrameHeader header = frame.header;
    if (!header.flags.response) {
        teardown(conn, Error(ErrorCode::protocol_error,
                             "the server sent a frame without the response flag"));
        return;
    }
    if (header.correlation_id == 0) {
        if (header.type != MessageType::goodbye) {
            teardown(conn, make_error(ErrorCode::protocol_error,
                                      "the server sent an unsolicited {} frame",
                                      protocol::to_string(header.type)));
            return;
        }
        const Result<protocol::ResponseEnvelope> goodbye =
            protocol::decode_response_envelope(frame.payload);
        std::string reason = "malformed goodbye";
        if (goodbye.ok() && !goodbye->status.ok()) {
            reason = goodbye->status.error().to_string();
        }
        teardown(conn, Error(ErrorCode::connection_lost,
                             "the server closed the connection (" + reason + ")"));
        return;
    }
    const auto entry = conn->in_flight.find(header.correlation_id);
    if (entry == conn->in_flight.end()) {
        teardown(conn, make_error(ErrorCode::protocol_error,
                                  "the server answered unknown correlation id {}",
                                  header.correlation_id));
        return;
    }
    const std::uint64_t seq = entry->second;
    const auto it = ops_.find(seq);
    if (it != ops_.end() && it->second->type != header.type) {
        teardown(conn, make_error(ErrorCode::protocol_error,
                                  "the server answered a {} request with a {} response",
                                  protocol::to_string(it->second->type),
                                  protocol::to_string(header.type)));
        return;
    }
    conn->in_flight.erase(entry);
    failures_ = 0;  // the connection works
    if (it == ops_.end()) {
        update_stats();  // abandoned by its caller: discard the answer
        pump();
        return;
    }
    const MessageType type = it->second->type;
    const Retry retry = it->second->retry;
    Result<protocol::ResponseEnvelope> envelope = protocol::decode_response_envelope(frame.payload);
    if (!envelope.ok()) {
        const Error error = with_context(envelope.error(), "malformed response envelope");
        finish(seq, malformed_response(retry, error));
        teardown(conn, error);
        return;
    }
    if (!envelope->status.ok()) {
        finish(seq, server_error(type, envelope->status.error()));
    } else {
        const std::size_t body_offset = frame.payload.size() - envelope->body.size();
        finish(seq, Reply{.payload = std::move(frame.payload), .body_offset = body_offset});
    }
    pump();
}

void Core::teardown(const std::shared_ptr<Connection>& conn, const Error& cause) {
    if (conn->dead) {
        return;
    }
    conn->dead = true;
    conn->open = false;
    conn->cause = cause;
    asio::error_code ignored;
    conn->tcp().close(ignored);
    conn->timer.cancel();
    if (conn_ == conn) {
        conn_.reset();
    }
    const std::map<std::uint64_t, std::uint64_t> in_flight = std::exchange(conn->in_flight, {});
    for (const auto& [correlation_id, seq] : in_flight) {
        const auto it = ops_.find(seq);
        // A request still being written is settled by the write's handler;
        // one already re-queued needs nothing.
        if (it == ops_.end() || it->second->phase != Phase::sent) {
            continue;
        }
        Op& op = *it->second;
        if (resendable(op.retry)) {
            op.phase = Phase::queued;
            queue_.insert(seq);
            continue;
        }
        finish(seq, Error(ErrorCode::outcome_unknown,
                          "the connection was lost after the request was sent (" + cause.to_string()
                              + ")"));
    }
    last_error_ = cause;
    update_stats();
    ensure_connection();
}

// ---- Connections (I/O thread) ----

void Core::ensure_connection() {
    if (shutting_down_ || connecting_ || (conn_ && conn_->open) || queue_.empty()) {
        return;
    }
    connecting_ = true;
    spawn(maintain_connection());
}

void Core::on_connected(const std::shared_ptr<Connection>& conn) {
    conn->open = true;
    conn_ = conn;
    last_error_.reset();
    peer_max_payload_.store(conn->peer_max_payload, std::memory_order_relaxed);
    stat_connections_.fetch_add(1, std::memory_order_relaxed);
    update_stats();
    spawn(read_loop(conn));
    pump();
}

// How connect() reports the deadline cutting an attempt off depends on what
// the attempt had found out. One that had not reached the server yet
// (resolving the address or waiting for the TCP connection) found out
// nothing, so after earlier attempts failed, the latest of their failures is
// still the answer: unavailable, with its message. A cut-off of the first
// attempt has nothing else to report, and one after the attempt reached the
// server means the server is not answering: both are timed_out.
asio::awaitable<void> Core::initial_connect(Deadline deadline, std::function<void(Status)> done) {
    connecting_ = true;
    Status result;
    std::uint32_t failures = 0;
    std::optional<Error> latest;  // the latest failure of an attempt that ran its course
    for (;;) {
        auto conn = std::make_shared<Connection>(io_, tls_context_.get(), ++attempts_);
        attempt_ = conn;
        Status attempt = co_await handshake(conn, deadline);
        attempt_.reset();
        if (shutting_down_) {
            result = Error(ErrorCode::cancelled, "the client was closed while connecting");
            break;
        }
        if (attempt.ok()) {
            on_connected(conn);
            break;
        }
        stat_connect_failures_.fetch_add(1, std::memory_order_relaxed);
        if (attempt.code() == ErrorCode::timed_out && latest && !reached_server(conn->step)) {
            result = make_error(ErrorCode::unavailable,
                                "{} ({} attempts within {} ms; the last was cut off while {})",
                                latest->message(), failures + 1, options_.connect_timeout.count(),
                                describe(conn->step));
            break;
        }
        last_error_ = attempt.error();
        if (is_fatal(attempt.code()) || attempt.code() == ErrorCode::timed_out) {
            result = std::move(attempt);
            break;
        }
        ++failures;
        latest = attempt.error();
        const std::chrono::milliseconds delay = backoff_.next(failures, rng_);
        if (deadline.remaining() <= delay) {
            result =
                make_error(ErrorCode::unavailable, "{} ({} attempts within {} ms)",
                           attempt.error().message(), failures, options_.connect_timeout.count());
            break;
        }
        backoff_timer_.expires_after(delay);
        asio::error_code ignored;
        co_await backoff_timer_.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
        if (shutting_down_) {
            result = Error(ErrorCode::cancelled, "the client was closed while connecting");
            break;
        }
    }
    connecting_ = false;
    done(std::move(result));
    ensure_connection();
}

asio::awaitable<void> Core::maintain_connection() {
    while (!shutting_down_ && !queue_.empty()) {
        if (failures_ > 0) {
            backoff_timer_.expires_after(backoff_.next(failures_, rng_));
            asio::error_code ignored;
            co_await backoff_timer_.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
            if (shutting_down_ || queue_.empty()) {
                break;
            }
        }
        // Reset when the connection answers a request, so a server that
        // accepts and drops connections still meets a growing backoff.
        ++failures_;
        auto conn = std::make_shared<Connection>(io_, tls_context_.get(), ++attempts_);
        attempt_ = conn;
        Status attempt = co_await handshake(conn, Deadline::after(options_.connect_timeout));
        attempt_.reset();
        if (shutting_down_) {
            break;
        }
        if (attempt.ok()) {
            on_connected(conn);
            break;
        }
        stat_connect_failures_.fetch_add(1, std::memory_order_relaxed);
        last_error_ = attempt.error();
        update_stats();
        if (is_fatal(attempt.code())) {
            // Another attempt would get the same answer: fail what waits.
            const std::vector<std::uint64_t> waiting(queue_.begin(), queue_.end());
            for (const std::uint64_t seq : waiting) {
                finish(seq, attempt.error());
            }
            break;
        }
    }
    connecting_ = false;
}

void Core::abort_attempt(Connection& conn) {
    conn.aborted = true;
    conn.resolver.cancel();
    conn.stall.cancel();
    asio::error_code ignored;
    conn.tcp().close(ignored);
}

asio::awaitable<Status> Core::handshake(std::shared_ptr<Connection> conn, Deadline deadline) {
    // When the deadline passes, aborting fails whichever step is pending;
    // the flag lets the failure be reported as a timeout.
    if (!deadline.is_never()) {
        conn->timer.expires_at(deadline.time_point());
        conn->timer.async_wait([conn](const asio::error_code& ec) {
            if (!ec) {
                conn->handshake_expired = true;
                abort_attempt(*conn);
            }
        });
    }
    Status result = co_await establish(conn);
    conn->timer.cancel();
    if (!result.ok() && conn->handshake_expired) {
        co_return make_error(ErrorCode::timed_out, "timed out {} ({}:{})", describe(conn->step),
                             options_.host, options_.port);
    }
    co_return result;
}

asio::awaitable<Status> Core::enter(std::shared_ptr<Connection> conn, ConnectStep step) {
    // A resolve cannot be cancelled once it has finished, and a TCP connect
    // reopens a closed socket, so an aborted attempt is stopped here rather
    // than by the step it would start. The failure is reported against the
    // step that was in progress when the attempt was aborted.
    if (conn->aborted) {
        co_return attempt_aborted();
    }
    conn->step = step;
    if (step_hook_) {
        const std::chrono::milliseconds wait = step_hook_(conn->attempt, step);
        if (wait > std::chrono::milliseconds::zero()) {
            conn->stall.expires_after(wait);
            asio::error_code ignored;
            co_await conn->stall.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
            if (conn->aborted) {
                co_return attempt_aborted();
            }
        }
    }
    co_return Status{};
}

// GCC 13 at -O2 reports -Wmismatched-new-delete for this coroutine: after
// inlining it pairs the aligned allocation of Asio's recycling frame
// allocator with the frame's sized operator delete, which Asio routes back to
// the same allocator. A false positive in Asio's code, local to GCC and to
// this function; every other warning stays on.
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
#endif
asio::awaitable<Status> Core::establish(std::shared_ptr<Connection> conn) {
    const std::string where = std::format("{}:{}", options_.host, options_.port);
    asio::error_code ec;
    RIVET_CO_TRY(co_await enter(conn, ConnectStep::resolving));
    const asio::ip::tcp::resolver::results_type endpoints =
        co_await conn->resolver.async_resolve(options_.host, std::to_string(options_.port),
                                              asio::redirect_error(asio::use_awaitable, ec));
    if (ec) {
        co_return make_error(ErrorCode::unavailable, "cannot resolve {}: {}", options_.host,
                             ec.message());
    }
    RIVET_CO_TRY(co_await enter(conn, ConnectStep::connecting));
    co_await asio::async_connect(conn->tcp(), endpoints,
                                 asio::redirect_error(asio::use_awaitable, ec));
    if (ec) {
        co_return make_error(ErrorCode::unavailable, "cannot connect to {}: {}", where,
                             ec.message());
    }
    conn->tcp().set_option(asio::ip::tcp::no_delay(true), ec);  // latency only; best effort

    if (conn->tls) {
        RIVET_CO_TRY(co_await enter(conn, ConnectStep::tls_handshake));
        const std::string& name =
            options_.tls.server_name.empty() ? options_.host : options_.tls.server_name;
        RIVET_CO_TRY(security::prepare_client_stream(*conn->tls, name));
        co_await conn->tls->async_handshake(asio::ssl::stream_base::client,
                                            asio::redirect_error(asio::use_awaitable, ec));
        if (ec) {
            co_return tls_handshake_error(ec, where);
        }
    }

    RIVET_CO_TRY(co_await enter(conn, ConnectStep::hello));
    const protocol::HelloRequest hello{.versions = protocol::kSupportedProtocolVersions,
                                       .max_payload_size = options_.max_response_bytes,
                                       .client_name = options_.client_name};
    RIVET_ASSIGN_OR_CO_RETURN(Bytes hello_body, encode_body(hello));
    RIVET_ASSIGN_OR_CO_RETURN(const Bytes hello_answer,
                              co_await exchange(conn, MessageType::hello, std::move(hello_body)));
    RIVET_ASSIGN_OR_CO_RETURN(const protocol::HelloResponse negotiated,
                              protocol::HelloResponse::decode(hello_answer, hello.versions));
    conn->peer_max_payload = negotiated.max_payload_size;
    conn->max_in_flight =
        std::min(options_.max_in_flight_requests, negotiated.max_in_flight_requests);
    conn->decoder.set_max_payload_size(options_.max_response_bytes);

    if (options_.token) {
        RIVET_CO_TRY(co_await enter(conn, ConnectStep::authenticating));
        const protocol::AuthenticateRequest authenticate{
            .mechanism = std::string(protocol::kTokenMechanism),
            .credential = to_bytes(*options_.token)};
        RIVET_ASSIGN_OR_CO_RETURN(Bytes auth_body, encode_body(authenticate));
        RIVET_ASSIGN_OR_CO_RETURN(
            const Bytes auth_answer,
            co_await exchange(conn, MessageType::authenticate, std::move(auth_body)));
        if (Result<protocol::AuthenticateResponse> principal =
                protocol::AuthenticateResponse::decode(auth_answer);
            !principal.ok()) {
            co_return std::move(principal).error();
        }
    }
    co_return Status{};
}
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif

asio::awaitable<Result<Bytes>> Core::exchange(std::shared_ptr<Connection> conn, MessageType type,
                                              Bytes body) {
    const std::uint64_t correlation_id = conn->next_correlation_id++;
    RIVET_ASSIGN_OR_CO_RETURN(const Bytes frame,
                              protocol::encode_frame(type, {}, correlation_id, body));
    asio::error_code ec;
    co_await conn->write(asio::buffer(frame.data(), frame.size()),
                         asio::redirect_error(asio::use_awaitable, ec));
    if (ec) {
        co_return make_error(ErrorCode::unavailable, "{}: write failed: {}", describe(conn->step),
                             ec.message());
    }
    Result<protocol::Frame> reply = co_await read_frame(conn);
    if (!reply.ok()) {
        const ErrorCode code =
            reply.code() == ErrorCode::connection_lost ? ErrorCode::unavailable : reply.code();
        co_return make_error(code, "{}: {}", describe(conn->step), reply.error().message());
    }
    const protocol::FrameHeader& header = reply->header;
    if (header.correlation_id == 0 && header.type == MessageType::goodbye) {
        const Result<protocol::ResponseEnvelope> goodbye =
            protocol::decode_response_envelope(reply->payload);
        co_return make_error(ErrorCode::unavailable, "the server refused the connection ({})",
                             goodbye.ok() && !goodbye->status.ok()
                                 ? goodbye->status.error().to_string()
                                 : std::string("malformed goodbye"));
    }
    if (!header.flags.response || header.type != type || header.correlation_id != correlation_id) {
        co_return make_error(ErrorCode::protocol_error, "{}: unexpected {} frame for id {}",
                             describe(conn->step), protocol::to_string(header.type),
                             header.correlation_id);
    }
    RIVET_ASSIGN_OR_CO_RETURN(const protocol::ResponseEnvelope envelope,
                              protocol::decode_response_envelope(reply->payload));
    RIVET_CO_TRY(envelope.status);
    co_return Bytes(envelope.body.begin(), envelope.body.end());
}

asio::awaitable<Result<protocol::Frame>> Core::read_frame(std::shared_ptr<Connection> conn) {
    for (;;) {
        if (!conn->pending.empty()) {
            RIVET_ASSIGN_OR_CO_RETURN(std::optional<protocol::Frame> frame,
                                      conn->decoder.next(conn->pending));
            if (frame) {
                co_return std::move(*frame);
            }
        }
        asio::error_code ec;
        const std::size_t received = co_await conn->read_some(
            asio::buffer(conn->read_buffer.data(), conn->read_buffer.size()),
            asio::redirect_error(asio::use_awaitable, ec));
        if (ec) {
            if (ec == asio::error::eof || ec == asio::ssl::error::stream_truncated) {
                co_return Error(ErrorCode::connection_lost, "the server closed the connection");
            }
            co_return make_error(ErrorCode::connection_lost, "read failed: {}", ec.message());
        }
        conn->pending = ByteSpan(conn->read_buffer).first(received);
    }
}

asio::awaitable<void> Core::read_loop(std::shared_ptr<Connection> conn) {
    while (!conn->dead) {
        Result<protocol::Frame> frame = co_await read_frame(conn);
        if (conn->dead) {
            co_return;
        }
        if (!frame.ok()) {
            teardown(conn, frame.error());
            co_return;
        }
        on_frame(conn, std::move(frame).value());
    }
}

void Core::shutdown_io() {
    shutting_down_ = true;
    backoff_timer_.cancel();
    if (attempt_) {
        abort_attempt(*attempt_);
    }
    const std::vector<std::uint64_t> live = [this] {
        std::vector<std::uint64_t> seqs;
        seqs.reserve(ops_.size());
        for (const auto& [seq, op] : ops_) {
            seqs.push_back(seq);
        }
        return seqs;
    }();
    for (const std::uint64_t seq : live) {
        const auto it = ops_.find(seq);
        if (it != ops_.end()) {
            finish(seq, closed_error(*it->second));
        }
    }
    if (conn_) {
        const std::shared_ptr<Connection> conn = std::exchange(conn_, nullptr);
        conn->dead = true;
        conn->open = false;
        conn->in_flight.clear();
        asio::error_code ignored;
        conn->tcp().close(ignored);
    }
    for (const std::function<void()>& hook : shutdown_hooks_) {
        hook();
    }
    update_stats();
    work_.reset();
}

}  // namespace rivet::client
