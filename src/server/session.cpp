#include "server/session.hpp"

#include <algorithm>
#include <vector>

#include <asio/bind_cancellation_slot.hpp>
#include <asio/co_spawn.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/this_coro.hpp>
#include <asio/use_awaitable.hpp>

#include "base/assert.hpp"
#include "base/checked.hpp"
#include "base/try.hpp"
#include "observability/log.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/hello.hpp"

namespace rivet::server {
namespace {

using protocol::MessageType;

constexpr std::size_t kReadBufferSize = 64U << 10U;
// Frames gathered into one write.
constexpr std::size_t kMaxFramesPerWrite = 64;
// After its last response a closing session waits this long, at most, for the
// peer to close first, discarding what it still sends. Closing a socket with
// unread input makes TCP reset the connection, which can destroy responses
// the peer has not read yet.
constexpr std::chrono::milliseconds kCloseLinger{1000};

std::string describe(const std::exception_ptr& error) {
    try {
        std::rethrow_exception(error);
    } catch (const std::exception& e) {
        return e.what();
    } catch (...) {
        return "unknown exception";
    }
}

}  // namespace

void ServerCounters::raise(std::atomic<std::size_t>& peak, std::size_t value) noexcept {
    std::size_t current = peak.load(std::memory_order_relaxed);
    while (value > current
           && !peak.compare_exchange_weak(current, value, std::memory_order_relaxed)) {
    }
}

std::shared_ptr<Session> Session::create(std::unique_ptr<Transport> transport,
                                         SessionEnvironment& environment,
                                         std::function<void()> on_finished) {
    return std::make_shared<Session>(Passkey{}, std::move(transport), environment,
                                     std::move(on_finished));
}

Session::Session(Passkey, std::unique_ptr<Transport> transport, SessionEnvironment& environment,
                 std::function<void()> on_finished)
    : env_(environment),
      transport_(std::move(transport)),
      executor_(transport_->executor()),
      on_finished_(std::move(on_finished)),
      read_buffer_(kReadBufferSize),
      changed_(executor_),
      watchdog_timer_(executor_),
      close_timer_(executor_),
      accepted_at_(SteadyClock::now()),
      last_activity_(accepted_at_),
      principal_(anonymous_principal()) {}

Session::~Session() {
    if (counted_principal_) {
        env_.quotas.remove_connection(principal_.name);
    }
    env_.counters.outbound_bytes.fetch_sub(outbound_bytes_, std::memory_order_relaxed);
    if (on_finished_) {
        on_finished_();
    }
}

void Session::start() {
    // Spawned from one handler on the session's strand: each coroutine runs
    // until its first suspension before anything else on the strand can, so
    // none can see the session close before it has started. Spawned one by
    // one from the accepting thread, the reader could fail (a peer that
    // reset at once) and close the session before the watchdog first ran.
    asio::post(executor_, [self = shared_from_this()] {
        const auto on_done = [self](const std::exception_ptr& error) {
            if (error) {
                obs::log_error("session_exception",
                               {{"peer", self->transport_->peer()}, {"what", describe(error)}});
                self->abort("internal error");
            }
        };
        asio::co_spawn(self->executor_, self->watch(self), on_done);
        asio::co_spawn(self->executor_, self->write_loop(self), on_done);
        asio::co_spawn(self->executor_, self->read_loop(self), on_done);
    });
}

void Session::shutdown() {
    asio::post(executor_, [self = shared_from_this()] {
        self->begin_close(
            {.goodbye = make_error(ErrorCode::unavailable, "the server is shutting down"),
             .cancel_long_polls = true});
    });
}

bool Session::must_pause() const noexcept {
    return in_flight_.size() >= env_.config.max_in_flight_requests
           || outbound_bytes_ >= env_.config.max_outbound_bytes;
}

asio::awaitable<void> Session::read_loop([[maybe_unused]] std::shared_ptr<Session> self) {
    {
        asio::error_code ec;
        co_await transport_->handshake(ec);
        if (ec) {
            // A plaintext client on a TLS port lands here, as does a client
            // that rejected the certificate; neither can be sent a frame.
            obs::log_debug("tls_handshake_failed",
                           {{"peer", transport_->peer()}, {"reason", ec.message()}});
            abort("handshake failed");
            co_return;
        }
    }
    for (;;) {
        while (phase_ == Phase::open && must_pause()) {
            co_await changed_.wait();
        }
        if (phase_ == Phase::closed) {
            co_return;
        }
        asio::error_code ec;
        const std::size_t n = co_await transport_->read_some(read_buffer_, ec);
        if (ec || n == 0) {
            on_end_of_stream(ec);
            co_return;
        }
        if (!accepting()) {
            continue;  // closing: discard what the peer still sends
        }
        last_activity_ = SteadyClock::now();
        ByteSpan chunk(read_buffer_.data(), n);
        while (!chunk.empty() && accepting()) {
            while (phase_ == Phase::open && must_pause()) {
                co_await changed_.wait();
            }
            if (!accepting()) {
                break;
            }
            Result<std::optional<protocol::Frame>> frame = decoder_.next(chunk);
            ServerCounters::raise(env_.counters.peak_session_inbound_bytes,
                                  decoder_.allocated_payload_bytes());
            if (!frame.ok()) {
                fail(std::move(frame).error());
                break;
            }
            if (!frame->has_value()) {
                break;
            }
            on_frame(std::move(**frame));
        }
    }
}

asio::awaitable<void> Session::write_loop([[maybe_unused]] std::shared_ptr<Session> self) {
    std::vector<Outgoing> batch;
    std::vector<asio::const_buffer> buffers;
    for (;;) {
        while (outbound_.empty() && phase_ != Phase::closed) {
            co_await changed_.wait();
        }
        if (phase_ == Phase::closed) {
            co_return;
        }
        batch.clear();
        buffers.clear();
        std::size_t bytes = 0;
        while (!outbound_.empty() && batch.size() < kMaxFramesPerWrite) {
            batch.push_back(std::move(outbound_.front()));
            outbound_.pop_front();
        }
        for (const Outgoing& frame : batch) {
            buffers.push_back(asio::buffer(frame.header));
            if (!frame.payload.empty()) {
                buffers.push_back(asio::buffer(frame.payload));
            }
            bytes += frame.size();
        }
        asio::error_code ec;
        co_await transport_->write(buffers, ec);
        outbound_bytes_ -= bytes;
        env_.counters.outbound_bytes.fetch_sub(bytes, std::memory_order_relaxed);
        last_activity_ = SteadyClock::now();
        changed_.notify_all();
        if (ec) {
            abort("write failed: " + ec.message());
            co_return;
        }
    }
}

asio::awaitable<void> Session::watch([[maybe_unused]] std::shared_ptr<Session> self) {
    const ServerConfig& config = env_.config;
    for (;;) {
        // The session may have closed before this coroutine first ran; then
        // nobody would cancel the timer armed below.
        if (!accepting()) {
            co_return;
        }
        const MonoTime deadline = phase_ == Phase::handshake
                                      ? accepted_at_ + config.handshake_timeout
                                      : last_activity_ + config.idle_timeout;
        watchdog_timer_.expires_at(deadline);
        asio::error_code ec;
        co_await watchdog_timer_.async_wait(asio::redirect_error(asio::use_awaitable, ec));
        if (!accepting()) {
            co_return;
        }
        const MonoTime now = SteadyClock::now();
        if (phase_ == Phase::handshake) {
            if (now >= accepted_at_ + config.handshake_timeout) {
                fail(make_error(ErrorCode::timed_out, "no Hello within {} ms",
                                config.handshake_timeout.count()));
                co_return;
            }
            continue;
        }
        if (!in_flight_.empty() || outbound_bytes_ > 0) {
            last_activity_ = now;  // busy, not idle
            continue;
        }
        if (now >= last_activity_ + config.idle_timeout) {
            fail(make_error(ErrorCode::timed_out, "connection idle for {} ms",
                            config.idle_timeout.count()));
            co_return;
        }
    }
}

void Session::on_end_of_stream(const asio::error_code& ec) {
    peer_closed_ = true;
    changed_.notify_all();
    if (!accepting()) {
        return;  // a closing session is waiting for exactly this
    }
    if (ec && ec != asio::error::eof) {
        abort("read failed: " + ec.message());
        return;
    }
    if (!decoder_.at_frame_boundary()) {
        obs::log_info("peer_closed_mid_frame", {{"peer", transport_->peer()}});
    }
    // The peer may have half-closed and still be waiting for its responses.
    begin_close({.goodbye = std::nullopt, .cancel_long_polls = false});
}

void Session::on_frame(protocol::Frame frame) {
    const protocol::FrameHeader& header = frame.header;
    if (header.flags.response) {
        fail(make_error(ErrorCode::protocol_error, "a client frame has the response flag set"));
        return;
    }
    if (header.correlation_id == 0) {
        fail(make_error(ErrorCode::protocol_error,
                        "correlation id 0 is reserved for unsolicited server frames"));
        return;
    }
    if (phase_ == Phase::handshake) {
        if (header.type != MessageType::hello) {
            fail(make_error(ErrorCode::protocol_error, "the first frame must be Hello, not {}",
                            to_string(header.type)));
            return;
        }
        on_hello(frame);
        return;
    }
    if (header.type == MessageType::hello) {
        fail(make_error(ErrorCode::protocol_error, "Hello was already exchanged"));
        return;
    }
    if (in_flight_.contains(header.correlation_id)) {
        fail(make_error(ErrorCode::protocol_error, "correlation id {} is already in flight",
                        header.correlation_id));
        return;
    }
    if (header.type == MessageType::authenticate) {
        on_authenticate(frame);
        return;
    }
    if (!Dispatcher::serves(header.type)) {
        respond(header,
                error_payload(make_error(ErrorCode::unsupported, "message type {} is not supported",
                                         static_cast<unsigned>(header.type))));
        return;
    }
    if (!authenticated_) {
        if (env_.audit != nullptr && !audited_unauthenticated_) {
            audited_unauthenticated_ = true;
            const Result<Request> attempted = Dispatcher::decode(header.type, frame.payload);
            env_.audit->record("unauthenticated_request",
                               {{"peer", transport_->peer()},
                                {"request", to_string(header.type)},
                                {"resource", attempted.ok() ? Dispatcher::resource_of(*attempted)
                                                            : std::string("(malformed)")}});
        }
        respond(header, error_payload(make_error(ErrorCode::unauthenticated,
                                                 "authenticate before sending {}",
                                                 to_string(header.type))));
        return;
    }
    Result<Request> request = Dispatcher::decode(header.type, frame.payload);
    if (!request.ok()) {
        // A malformed body: answer it, then close (wire-protocol.md §9 rule 4).
        respond(header, error_payload(request.error()));
        begin_close({.goodbye = std::nullopt, .cancel_long_polls = true});
        return;
    }
    start_request(std::move(frame), std::move(request).value());
}

void Session::on_hello(const protocol::Frame& frame) {
    Result<protocol::HelloRequest> hello = protocol::HelloRequest::decode(frame.payload);
    Result<std::uint16_t> version = hello.ok()
                                        ? protocol::negotiate_protocol_version(hello->versions)
                                        : Result<std::uint16_t>(hello.error());
    if (!version.ok()) {
        // Answered in the Hello response, then the connection closes (§8).
        respond(frame.header, error_payload(version.error()));
        begin_close({.goodbye = std::nullopt, .cancel_long_polls = true});
        return;
    }
    if (!env_.authenticator.required()) {
        if (Status admitted = admit_principal(anonymous_principal()); !admitted.ok()) {
            respond(frame.header, error_payload(admitted.error()));
            begin_close({.goodbye = std::nullopt, .cancel_long_polls = true});
            return;
        }
        authenticated_ = true;
    }
    client_max_payload_ = hello->max_payload_size;
    phase_ = Phase::open;
    last_activity_ = SteadyClock::now();
    // The watchdog may be sleeping until the handshake deadline; wake it to
    // re-arm for the idle timeout.
    watchdog_timer_.cancel();
    decoder_.set_max_payload_size(env_.config.max_payload_size);
    respond(frame.header, ok_payload(protocol::HelloResponse{
                              .version = *version,
                              .max_payload_size = env_.config.max_payload_size,
                              .max_in_flight_requests = env_.config.max_in_flight_requests}));
    obs::log_debug("session_opened", {{"peer", transport_->peer()},
                                      {"client", hello->client_name},
                                      {"protocol_version", *version}});
}

void Session::on_authenticate(const protocol::Frame& frame) {
    Result<protocol::AuthenticateRequest> request =
        protocol::AuthenticateRequest::decode(frame.payload);
    if (!request.ok()) {
        respond(frame.header, error_payload(request.error()));
        begin_close({.goodbye = std::nullopt, .cancel_long_polls = true});
        return;
    }
    if (env_.authenticator.required() && counted_principal_) {
        // One identity per connection: switching principals mid-stream
        // would race with the requests already running under the first.
        respond(frame.header,
                error_payload(make_error(ErrorCode::invalid_argument,
                                         "this connection is already authenticated as {}",
                                         principal_.name)));
        return;
    }
    // Authenticate runs inline, before the next frame is read, so requests
    // pipelined behind it see its outcome.
    Result<Principal> principal =
        env_.authenticator.authenticate(request->mechanism, request->credential);
    if (!principal.ok()) {
        ++authentication_failures_;
        // The credential never appears in a log line or an error.
        obs::log_info("authentication_failed", {{"peer", transport_->peer()},
                                                {"mechanism", request->mechanism},
                                                {"credential", obs::Redacted{}},
                                                {"reason", principal.error().message()}});
        if (env_.audit != nullptr) {
            env_.audit->record("authentication_failed", {{"peer", transport_->peer()},
                                                         {"mechanism", request->mechanism},
                                                         {"reason", principal.error().message()}});
        }
        respond(frame.header, error_payload(principal.error()));
        if (authentication_failures_ >= env_.config.max_authentication_failures) {
            if (env_.audit != nullptr) {
                env_.audit->record("authentication_lockout",
                                   {{"peer", transport_->peer()},
                                    {"failures", authentication_failures_},
                                    {"action", "connection closed"}});
            }
            fail(make_error(ErrorCode::unauthenticated, "too many failed authentication attempts"));
        }
        return;
    }
    const protocol::AuthenticateResponse response{.principal = principal->name};
    if (Status valid = response.validate(); !valid.ok()) {
        obs::log_error("invalid_principal", {{"detail", valid.error().message()}});
        respond(frame.header, error_payload(make_error(ErrorCode::internal,
                                                       "the server produced an invalid response")));
        return;
    }
    if (Status admitted = admit_principal(*principal); !admitted.ok()) {
        if (env_.audit != nullptr) {
            env_.audit->record("authentication_refused", {{"principal", principal->name},
                                                          {"peer", transport_->peer()},
                                                          {"reason", admitted.error().message()}});
        }
        respond(frame.header, error_payload(admitted.error()));
        begin_close({.goodbye = std::nullopt, .cancel_long_polls = true});
        return;
    }
    authenticated_ = true;
    obs::log_info("session_authenticated",
                  {{"peer", transport_->peer()}, {"principal", principal_.name}});
    if (env_.audit != nullptr) {
        env_.audit->record("authenticated", {{"principal", principal_.name},
                                             {"peer", transport_->peer()},
                                             {"mechanism", request->mechanism}});
    }
    respond(frame.header, ok_payload(response));
}

Status Session::admit_principal(Principal principal) {
    if (!env_.quotas.add_connection(principal.name)) {
        return make_error(ErrorCode::resource_exhausted,
                          "principal {} is at its limit of {} connections", principal.name,
                          env_.config.quotas.max_connections_per_principal);
    }
    principal_ = std::move(principal);
    counted_principal_ = true;
    return {};
}

void Session::start_request(protocol::Frame frame, Request request) {
    const std::uint64_t id = frame.header.correlation_id;
    auto cancel = std::make_unique<asio::cancellation_signal>();
    const asio::cancellation_slot slot = cancel->slot();
    in_flight_.emplace(id, InFlight{.type = frame.header.type, .cancel = std::move(cancel)});
    env_.counters.in_flight_requests.fetch_add(1, std::memory_order_relaxed);
    auto self = shared_from_this();
    // Moving the payload keeps its buffer, so the request's views stay valid.
    asio::co_spawn(executor_,
                   run_request(self, frame.header, std::move(frame.payload), std::move(request)),
                   asio::bind_cancellation_slot(slot, [self, id](const std::exception_ptr& error) {
                       self->request_finished(id, error);
                   }));
}

asio::awaitable<void> Session::run_request([[maybe_unused]] std::shared_ptr<Session> self,
                                           protocol::FrameHeader header, Bytes payload,
                                           Request request) {
    if (phase_ == Phase::closed) {
        co_return;  // nobody is left to answer; the request was not applied
    }
    // A closing session's cancellation must surface as a result, never as an
    // exception: with Asio's default, the first co_await after a cancellation
    // throws, which would turn an ordinary close into an internal error.
    co_await asio::this_coro::throw_if_cancelled(false);
    // Quotas are applied by the dispatcher, after authorization.
    const RequestContext context{.principal = principal_,
                                 .peer = transport_->peer(),
                                 .client_max_payload = client_max_payload_};
    Bytes response = co_await env_.dispatcher.execute(request, payload, context);
    respond(header, std::move(response));
}

void Session::request_finished(std::uint64_t correlation_id, const std::exception_ptr& error) {
    const auto entry = in_flight_.find(correlation_id);
    RIVET_ASSERT(entry != in_flight_.end(), "a finished request was in flight");
    // The signal is still bound to the finished coroutine's slot while this
    // handler runs; destroy it afterwards.
    asio::post(executor_, [signal = std::move(entry->second.cancel)] {});
    in_flight_.erase(entry);
    env_.counters.in_flight_requests.fetch_sub(1, std::memory_order_relaxed);
    changed_.notify_all();
    if (error) {
        obs::log_error("request_exception",
                       {{"peer", transport_->peer()}, {"what", describe(error)}});
        fail(make_error(ErrorCode::internal, "internal server error"));
    }
}

void Session::respond(const protocol::FrameHeader& request, Bytes payload) {
    if (payload.size() > client_max_payload_) {
        payload = error_payload(make_error(ErrorCode::resource_exhausted,
                                           "the response is {} bytes, above the {} bytes this "
                                           "client accepts",
                                           payload.size(), client_max_payload_));
    }
    enqueue(request.type, request.correlation_id, std::move(payload));
}

void Session::enqueue(MessageType type, std::uint64_t correlation_id, Bytes payload) {
    if (phase_ == Phase::closed) {
        return;
    }
    const std::optional<std::uint32_t> size = checked_cast<std::uint32_t>(payload.size());
    RIVET_ASSERT(size && *size <= protocol::kMaxPayloadSize, "response fits in a frame");
    Outgoing frame{.header = {}, .payload = std::move(payload)};
    ByteWriter w(frame.header);
    const Status encoded = protocol::encode_frame_header({.type = type,
                                                          .flags = {.response = true},
                                                          .payload_size = *size,
                                                          .correlation_id = correlation_id},
                                                         w);
    RIVET_ASSERT(encoded.ok(), "response header encodes");
    outbound_bytes_ += frame.size();
    env_.counters.outbound_bytes.fetch_add(frame.size(), std::memory_order_relaxed);
    ServerCounters::raise(env_.counters.peak_session_outbound_bytes, outbound_bytes_);
    outbound_.push_back(std::move(frame));
    changed_.notify_all();
}

void Session::fail(Error error) {
    obs::log_info("session_closing", {{"peer", transport_->peer()},
                                      {"code", to_string(error.code())},
                                      {"reason", error.message()}});
    begin_close({.goodbye = std::move(error), .cancel_long_polls = true});
}

void Session::begin_close(CloseRequest request) {
    if (request.cancel_long_polls) {
        cancel_long_polls();
    }
    if (!accepting()) {
        return;
    }
    phase_ = Phase::closing;
    changed_.notify_all();
    auto self = shared_from_this();
    asio::co_spawn(executor_, drain_and_close(self, std::move(request)),
                   [self](const std::exception_ptr& error) {
                       if (error) {
                           obs::log_error("session_exception", {{"peer", self->transport_->peer()},
                                                                {"what", describe(error)}});
                           self->close_now();
                       }
                   });
}

asio::awaitable<void> Session::drain_and_close(std::shared_ptr<Session> self,
                                               CloseRequest request) {
    if (phase_ != Phase::closing) {
        co_return;  // closed at once before this coroutine first ran
    }
    const MonoTime deadline = SteadyClock::now() + env_.config.drain_timeout;
    const auto wake_at = [this, &self](MonoTime when) {
        close_timer_.expires_at(when);
        close_timer_.async_wait([self](const asio::error_code&) { self->changed_.notify_all(); });
    };
    const auto before = [](MonoTime when) { return SteadyClock::now() < when; };

    wake_at(deadline);
    while (phase_ == Phase::closing && !in_flight_.empty() && before(deadline)) {
        co_await changed_.wait();
    }
    if (phase_ == Phase::closing && !in_flight_.empty()) {
        obs::log_warn("drain_deadline_expired",
                      {{"peer", transport_->peer()}, {"in_flight", in_flight_.size()}});
    }
    if (phase_ == Phase::closing && request.goodbye) {
        enqueue(MessageType::goodbye, 0, error_payload(*request.goodbye));
    }
    while (phase_ == Phase::closing && outbound_bytes_ > 0 && before(deadline)) {
        co_await changed_.wait();
    }
    if (phase_ == Phase::closing && outbound_bytes_ == 0) {
        transport_->shutdown_send();
        const MonoTime linger_end = std::min(deadline, SteadyClock::now() + kCloseLinger);
        wake_at(linger_end);
        while (phase_ == Phase::closing && !peer_closed_ && before(linger_end)) {
            co_await changed_.wait();
        }
    }
    close_now();
    // close_now() does nothing if something else closed the session first;
    // the timer armed above must not keep the session alive either way.
    close_timer_.cancel();
}

void Session::abort(std::string_view reason) {
    obs::log_debug("session_aborted", {{"peer", transport_->peer()}, {"reason", reason}});
    close_now();
}

void Session::close_now() {
    if (phase_ == Phase::closed) {
        return;
    }
    phase_ = Phase::closed;
    cancel_long_polls();
    transport_->close();
    watchdog_timer_.cancel();
    close_timer_.cancel();
    // Frames still queued are dropped. A batch being written is released by
    // the writer when its write fails.
    std::size_t dropped = 0;
    for (const Outgoing& frame : outbound_) {
        dropped += frame.size();
    }
    outbound_.clear();
    outbound_bytes_ -= dropped;
    env_.counters.outbound_bytes.fetch_sub(dropped, std::memory_order_relaxed);
    changed_.notify_all();
}

void Session::cancel_long_polls() {
    for (auto& [id, request] : in_flight_) {
        if (request.type == MessageType::fetch) {
            request.cancel->emit(asio::cancellation_type::terminal);
        }
    }
}

}  // namespace rivet::server
