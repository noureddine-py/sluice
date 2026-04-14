#pragma once

// The SDK's connection engine, shared by Client, Producer and Consumer: one
// connection to one server, a bounded request queue, pipelining up to the
// negotiated in-flight limit, deadlines, reconnection with backoff, and the
// failure classification of delivery.md section 6 (see client.hpp for the
// rules as the application sees them).
//
// Threading. The Core owns one I/O thread running `io_`, started by the
// constructor and joined by close(). All request and connection state is
// touched only by handlers on that thread and needs no lock. `mu_` guards
// only `closing_`, which decides whether work may still be posted; it is
// held just long enough to post and never while a handler or a completion
// runs. Components built on the Core may call submit() and post() while
// holding their own mutex (their mutex is ordered before mu_), but must not
// hold it when calling close(), because close() runs the completions of
// everything outstanding.
//
// Requests. submit() hands a request to the I/O thread, which queues it in
// submission order, writes it when the connection is ready and an in-flight
// slot is free, and completes it exactly once, on the I/O thread: with the
// response, the server's error, or a client-side failure. Requests are
// written in submission order, also after a reconnection (requests that were
// never written keep their place), which is what lets the producer keep the
// order of batches per partition.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string_view>
#include <thread>
#include <vector>

#include <asio/awaitable.hpp>
#include <asio/error_code.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ssl/context.hpp>
#include <asio/steady_timer.hpp>

#include <rivet/client.hpp>
#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "base/clock.hpp"
#include "client/backoff.hpp"
#include "protocol/frame.hpp"
#include "protocol/frame_decoder.hpp"

namespace rivet::client {

// Whether a request may be written again after it may have reached the
// server.
enum class Retry : std::uint8_t {
    // Repeating it changes nothing (reads, heartbeats). Re-sent after a lost
    // connection until its deadline; fails with timed_out at the deadline and
    // cancelled when the client closes.
    safe,
    // It changes state. Re-queued only while it has never been written;
    // fails with not_sent if never written, outcome_unknown otherwise.
    once,
    // It changes state, but the server recognises a repeat and answers it
    // without applying it again (a deduplicating producer's batch,
    // delivery.md section 7). Re-sent after a lost connection like `safe`,
    // in its original order; fails like `once` when its deadline passes or
    // the client closes.
    idempotent,
};

// Whether a request may be written again after it may have reached the
// server.
[[nodiscard]] constexpr bool resendable(Retry retry) noexcept {
    return retry != Retry::once;
}

// A successful response: the frame payload and where its body starts.
struct Reply {
    Bytes payload;
    std::size_t body_offset = 0;

    // Aliases `payload`.
    [[nodiscard]] ByteSpan body() const noexcept { return ByteSpan(payload).subspan(body_offset); }
};

// Runs exactly once, on the I/O thread, or on the submitting thread when the
// core is already closed. Must not block.
using Completion = std::function<void(Result<Reply>)>;

struct Request {
    protocol::MessageType type{};
    Bytes body{};
    Deadline deadline = Deadline::never();
    Retry retry = Retry::once;
};

// The steps of a connection attempt, in order.
enum class ConnectStep : std::uint8_t {
    resolving,
    connecting,  // the TCP connection
    tls_handshake,
    hello,  // the Hello request and its response
    authenticating,
};

// What an attempt is doing at `step`, for messages ("timed out connecting").
[[nodiscard]] std::string_view describe(ConnectStep step) noexcept;

// Whether an attempt at `step` has reached the server: its TCP connection
// was accepted.
[[nodiscard]] constexpr bool reached_server(ConnectStep step) noexcept {
    return step >= ConnectStep::tls_handshake;
}

// A test seam. Called on the I/O thread as connection attempt `attempt`
// (counted from 1 over the core's life) enters `step`; the attempt then
// waits the returned time before carrying the step out, as if the step had
// taken that long. connect_timeout and close() cut the wait short like any
// step. May do other work, but must not block.
using ConnectStepHook =
    std::function<std::chrono::milliseconds(std::uint32_t attempt, ConnectStep step)>;

class Core {
  public:
    // invalid_argument naming the first option out of range.
    [[nodiscard]] static Status validate(const ClientOptions& options);

    // Starts the I/O thread; does not connect. Precondition: validate() ok.
    explicit Core(ClientOptions options, ConnectStepHook step_hook = {});
    Core(const Core&) = delete;
    Core& operator=(const Core&) = delete;
    ~Core();

    // Establishes the first connection, retrying with backoff until
    // connect_timeout passes; fails as Client::connect() documents.
    // Blocking; not on the I/O thread.
    [[nodiscard]] Status connect();

    // Thread-safe. See the class comment.
    void submit(Request request, Completion done);
    // submit() and wait. Blocking; not on the I/O thread.
    [[nodiscard]] Result<Reply> call(Request request);

    // Runs `fn` on the I/O thread. False, and `fn` is dropped, once closing.
    bool post(std::function<void()> fn);
    // Registers `hook` to run on the I/O thread when the core shuts down,
    // after every request has been completed. Components use it to cancel
    // their timers so that the I/O thread can finish. Call before connect().
    void on_shutdown(std::function<void()> hook);
    [[nodiscard]] asio::io_context& io() noexcept { return io_; }
    [[nodiscard]] bool on_io_thread() const noexcept;

    // Idempotent and thread-safe, but not from the I/O thread. Completes every
    // outstanding request (see Retry), closes the connection and joins the
    // I/O thread.
    void close() noexcept;
    [[nodiscard]] bool closed() const noexcept;

    [[nodiscard]] ClientStats stats() const noexcept;
    [[nodiscard]] const ClientOptions& options() const noexcept { return options_; }
    // The largest request payload the server accepts (from the latest Hello),
    // or 0 before the first connection.
    [[nodiscard]] std::uint32_t peer_max_payload() const noexcept {
        return peer_max_payload_.load(std::memory_order_relaxed);
    }

  private:
    enum class Phase : std::uint8_t { queued, writing, sent };

    struct Op;
    struct Connection;
    struct WriteEntry;

    void run_io() noexcept;

    // ---- I/O thread ----
    void accept(Request request, Completion done);
    void finish(std::uint64_t seq, Result<Reply> result);
    void expire(std::uint64_t seq);
    void pump();
    void on_written(const std::shared_ptr<Connection>& conn, std::vector<WriteEntry>& entries,
                    const asio::error_code& ec, std::size_t written);
    void on_frame(const std::shared_ptr<Connection>& conn, protocol::Frame frame);
    void teardown(const std::shared_ptr<Connection>& conn, const Error& cause);
    void ensure_connection();
    void on_connected(const std::shared_ptr<Connection>& conn);
    void shutdown_io();
    void update_stats() noexcept;

    [[nodiscard]] asio::awaitable<void> initial_connect(Deadline deadline,
                                                        std::function<void(Status)> done);
    [[nodiscard]] asio::awaitable<void> maintain_connection();
    [[nodiscard]] asio::awaitable<Status> handshake(std::shared_ptr<Connection> conn,
                                                    Deadline deadline);
    [[nodiscard]] asio::awaitable<Result<protocol::Frame>> read_frame(
        std::shared_ptr<Connection> conn);
    [[nodiscard]] asio::awaitable<Status> establish(std::shared_ptr<Connection> conn);
    // Moves an attempt on to `step`. Fails once the attempt has been
    // aborted, so that no step starts after its deadline.
    [[nodiscard]] asio::awaitable<Status> enter(std::shared_ptr<Connection> conn, ConnectStep step);
    // Ends an attempt: fails whichever of its steps is pending.
    static void abort_attempt(Connection& conn);
    // Writes one handshake request and returns the body of its answer.
    [[nodiscard]] asio::awaitable<Result<Bytes>> exchange(std::shared_ptr<Connection> conn,
                                                          protocol::MessageType type, Bytes body);
    [[nodiscard]] asio::awaitable<void> read_loop(std::shared_ptr<Connection> conn);

    [[nodiscard]] Error deadline_error(const Op& op) const;
    [[nodiscard]] Error closed_error(const Op& op) const;
    [[nodiscard]] std::string connection_state() const;
    void spawn(asio::awaitable<void> coroutine);

    const ClientOptions options_;
    const Backoff backoff_;
    const ConnectStepHook step_hook_;
    // Built by connect() when TLS is on, before the first connection.
    std::unique_ptr<asio::ssl::context> tls_context_;
    asio::io_context io_;
    std::optional<asio::executor_work_guard<asio::io_context::executor_type>> work_;

    // ---- I/O-thread state ----
    std::map<std::uint64_t, std::unique_ptr<Op>> ops_;  // every live request, by sequence
    std::set<std::uint64_t> queue_;                     // sequences waiting to be written
    std::uint64_t next_seq_ = 1;
    std::size_t pending_bytes_ = 0;
    std::shared_ptr<Connection> conn_;     // the open connection, if any
    std::shared_ptr<Connection> attempt_;  // a connection being established
    std::uint32_t attempts_ = 0;           // connection attempts started
    bool connecting_ = false;
    bool shutting_down_ = false;
    // Attempts since a connection last answered a request; drives backoff.
    std::uint32_t failures_ = 0;
    std::optional<Error> last_error_;
    asio::steady_timer backoff_timer_;
    std::mt19937_64 rng_;
    std::vector<std::function<void()>> shutdown_hooks_;

    // ---- Shared ----
    mutable std::mutex mu_;
    bool closing_ = false;  // guarded by mu_
    std::mutex join_mu_;    // serialises joining the thread; never held with mu_
    std::atomic<bool> closed_{false};
    std::atomic<bool> connected_{false};
    std::atomic<std::size_t> stat_pending_{0};
    std::atomic<std::size_t> stat_in_flight_{0};
    std::atomic<std::uint32_t> stat_max_in_flight_{0};
    std::atomic<std::uint64_t> stat_connections_{0};
    std::atomic<std::uint64_t> stat_connect_failures_{0};
    std::atomic<std::uint32_t> peer_max_payload_{0};

    std::thread thread_;
    std::thread::id io_thread_id_;
};

// Encodes a validated request body.
template <typename Message>
[[nodiscard]] Result<Bytes> encode_body(const Message& message) {
    if (Status valid = message.validate(); !valid.ok()) {
        return std::move(valid).error();
    }
    Bytes body;
    ByteWriter out(body);
    message.encode(out);
    return body;
}

// The error to report when a response body cannot be decoded: the server
// answered, but for a state-changing request what it did is unknown.
[[nodiscard]] Error malformed_response(Retry retry, const Error& error);

// Validates, encodes, calls and decodes. Not for responses that view their
// payload (FetchResponse).
template <typename Message>
[[nodiscard]] Result<typename Message::Response> call_message(Core& core, const Message& message,
                                                              Deadline deadline, Retry retry) {
    Result<Bytes> body = encode_body(message);
    if (!body.ok()) {
        return std::move(body).error();
    }
    Result<Reply> reply = core.call(Request{.type = Message::kType,
                                            .body = std::move(body).value(),
                                            .deadline = deadline,
                                            .retry = retry});
    if (!reply.ok()) {
        return std::move(reply).error();
    }
    Result<typename Message::Response> decoded = Message::Response::decode(reply->body());
    if (!decoded.ok()) {
        return malformed_response(retry, decoded.error());
    }
    return decoded;
}

}  // namespace rivet::client
