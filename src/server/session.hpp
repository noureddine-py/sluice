#pragma once

// One client connection (docs/contracts/wire-protocol.md, sections 3 to 7
// and 11).
//
// Execution: everything below runs on the session's strand (the transport's
// executor), as cooperating coroutines:
//   reader   reads the socket, reassembles frames, handles Hello and
//            Authenticate inline, and decodes and starts requests in order
//   writer   writes queued responses in completion order
//   watchdog enforces the handshake and idle timeouts
//   closer   drains and closes the connection, once
//   and one coroutine per request in flight.
// Each holds a shared_ptr to the session. The session's lifetime is the union
// of theirs, which is why it is shared-owned: it is destroyed when the last
// one finishes, and only then reports itself finished to the server.
//
// Flow control: the reader stops reading the socket while
// max_in_flight_requests requests are in flight or max_outbound_bytes of
// responses are queued. Nothing is failed or dropped; the peer's sends back
// up in TCP until it reads its responses.
//
// Buffers: a request owns its frame payload until its response is queued, so
// views into the payload (a Publish batch) never outlive it. Queued responses
// are owned by the outbound queue until written; nothing outside the session
// holds a reference to either.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/steady_timer.hpp>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "base/clock.hpp"
#include "protocol/frame.hpp"
#include "protocol/frame_decoder.hpp"
#include "server/access_control.hpp"
#include "server/dispatcher.hpp"
#include "server/server_config.hpp"
#include "server/signal.hpp"
#include "server/transport.hpp"

namespace rivet::server {

// Shared by the server and its sessions. Relaxed atomics: they are read for
// monitoring and tests, never to synchronise.
struct ServerCounters {
    std::atomic<std::size_t> active_connections{0};
    std::atomic<std::uint64_t> accepted_connections{0};
    std::atomic<std::uint64_t> rejected_connections{0};
    std::atomic<std::size_t> in_flight_requests{0};
    std::atomic<std::size_t> outbound_bytes{0};
    // The most response bytes any one session has had queued.
    std::atomic<std::size_t> peak_session_outbound_bytes{0};
    // The most payload storage any one session's frame decoder has held.
    std::atomic<std::size_t> peak_session_inbound_bytes{0};

    static void raise(std::atomic<std::size_t>& peak, std::size_t value) noexcept;
};

// What every session shares. Owned by the server, which outlives its sessions.
struct SessionEnvironment {
    const ServerConfig& config;
    Dispatcher& dispatcher;
    const Authenticator& authenticator;
    ServerCounters& counters;
};

class Session : public std::enable_shared_from_this<Session> {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // `on_finished` runs from the destructor, on whichever thread drops the
    // last reference; by then no coroutine of the session is running.
    [[nodiscard]] static std::shared_ptr<Session> create(std::unique_ptr<Transport> transport,
                                                         SessionEnvironment& environment,
                                                         std::function<void()> on_finished);

    Session(Passkey, std::unique_ptr<Transport> transport, SessionEnvironment& environment,
            std::function<void()> on_finished);
    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;
    ~Session();

    void start();

    // Thread-safe. An orderly close: stop reading, end long-poll fetches,
    // answer what is in flight (up to drain_timeout), send Goodbye
    // unavailable, close.
    void shutdown();

  private:
    enum class Phase : std::uint8_t { handshake, open, closing, closed };

    struct InFlight {
        protocol::MessageType type{};
        // Lets a closing session end a long-poll fetch early. Heap-allocated
        // because it must not move while bound to the request's coroutine.
        std::unique_ptr<asio::cancellation_signal> cancel;
    };

    struct Outgoing {
        Bytes header;
        Bytes payload;

        [[nodiscard]] std::size_t size() const noexcept { return header.size() + payload.size(); }
    };

    struct CloseRequest {
        std::optional<Error> goodbye;  // sent after the requests in flight are answered
        bool cancel_long_polls = true;
    };

    // Publishes to one partition run one at a time in arrival order, which
    // the delivery contract promises per connection (delivery.md §2): the
    // broker does not order concurrent publishes by when they were issued.
    using PartitionKey = std::pair<std::string, std::uint32_t>;
    struct PublishOrder {
        std::uint64_t next_ticket = 0;
        std::uint64_t serving = 0;
    };
    struct PublishTicket {
        PartitionKey key;
        std::uint64_t ticket = 0;
    };

    // Each coroutine takes `self` only to keep the session alive while it runs.
    [[nodiscard]] asio::awaitable<void> read_loop(std::shared_ptr<Session> self);
    [[nodiscard]] asio::awaitable<void> write_loop(std::shared_ptr<Session> self);
    [[nodiscard]] asio::awaitable<void> watch(std::shared_ptr<Session> self);
    [[nodiscard]] asio::awaitable<void> drain_and_close(std::shared_ptr<Session> self,
                                                        CloseRequest request);
    [[nodiscard]] asio::awaitable<void> run_request(std::shared_ptr<Session> self,
                                                    protocol::FrameHeader header, Bytes payload,
                                                    Request request,
                                                    std::optional<PublishTicket> ticket);

    void on_frame(protocol::Frame frame);
    void on_hello(const protocol::Frame& frame);
    void on_authenticate(const protocol::Frame& frame);
    void on_end_of_stream(const asio::error_code& ec);
    void start_request(protocol::Frame frame, Request request);
    void request_finished(std::uint64_t correlation_id, const std::exception_ptr& error);

    [[nodiscard]] bool accepting() const noexcept {
        return phase_ == Phase::handshake || phase_ == Phase::open;
    }
    [[nodiscard]] bool must_pause() const noexcept;

    void respond(const protocol::FrameHeader& request, Bytes payload);
    void enqueue(protocol::MessageType type, std::uint64_t correlation_id, Bytes payload);
    void begin_close(CloseRequest request);
    void fail(Error error);
    void abort(std::string_view reason);
    void close_now();
    // Ends every long-poll fetch in flight, repeating the cancellation until
    // they have all finished.
    void cancel_long_polls();
    // Emits cancellation to the fetches in flight; false if there are none.
    bool signal_long_polls();
    [[nodiscard]] asio::awaitable<void> keep_cancelling(std::shared_ptr<Session> self);

    SessionEnvironment& env_;
    std::unique_ptr<Transport> transport_;
    asio::any_io_executor executor_;
    std::function<void()> on_finished_;

    Phase phase_ = Phase::handshake;
    protocol::FrameDecoder decoder_;
    Bytes read_buffer_;
    Signal changed_;  // notified on every change a coroutine may be waiting for
    asio::steady_timer watchdog_timer_;
    asio::steady_timer close_timer_;
    asio::steady_timer cancel_timer_;
    bool cancelling_ = false;
    MonoTime accepted_at_;
    MonoTime last_activity_;
    bool peer_closed_ = false;

    std::uint32_t client_max_payload_ = protocol::kHandshakePayloadLimit;
    bool authenticated_ = false;
    unsigned authentication_failures_ = 0;
    Principal principal_;

    std::unordered_map<std::uint64_t, InFlight> in_flight_;
    std::map<PartitionKey, PublishOrder> publish_order_;
    std::deque<Outgoing> outbound_;
    std::size_t outbound_bytes_ = 0;  // queued plus being written
};

}  // namespace rivet::server
