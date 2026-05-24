#include "server/server.hpp"

#include <array>
#include <chrono>
#include <exception>
#include <utility>

#include <asio/as_tuple.hpp>
#include <asio/co_spawn.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include "base/try.hpp"
#include "observability/log.hpp"
#include "server/transport.hpp"

namespace rivet::server {
namespace {

// After a failed accept (typically out of file descriptors), wait before
// retrying instead of spinning.
constexpr std::chrono::milliseconds kAcceptBackoff{100};
// Connections being turned away at once. Beyond this an excess connection is
// closed without a Goodbye.
constexpr std::size_t kMaxConcurrentRejections = 64;
// How long a turned-away peer has to receive its Goodbye.
constexpr std::chrono::milliseconds kRejectLinger{1000};

const NoAuthentication& open_authenticator() {
    static const NoAuthentication instance;
    return instance;
}

const AllowAll& open_authorizer() {
    static const AllowAll instance;
    return instance;
}

}  // namespace

Result<std::unique_ptr<Server>> Server::create(const ServerConfig& config, broker::Broker& broker,
                                               ServerSecurity security) {
    RIVET_TRY(config.validate());
    auto server = std::make_unique<Server>(Passkey{}, config, broker, security);
    RIVET_TRY(server->listen());
    return server;
}

Server::Server(Passkey, const ServerConfig& config, broker::Broker& broker, ServerSecurity security)
    : config_(config),
      authenticator_(security.authenticator != nullptr ? *security.authenticator
                                                       : open_authenticator()),
      authorizer_(security.authorizer != nullptr ? *security.authorizer : open_authorizer()),
      authenticating_(security.authenticator != nullptr),
      tls_(security.tls),
      io_(static_cast<int>(config.io_threads)),
      accept_strand_(asio::make_strand(io_)),
      acceptor_(accept_strand_),
      accept_backoff_(accept_strand_),
      quotas_(config_.quotas, system_clock()),
      dispatcher_(broker, config_, authorizer_, quotas_, security.audit),
      environment_{.config = config_,
                   .dispatcher = dispatcher_,
                   .authenticator = authenticator_,
                   .quotas = quotas_,
                   .counters = counters_,
                   .audit = security.audit} {}

Server::~Server() {
    stop();
}

Status Server::listen() {
    asio::error_code ec;
    const asio::ip::address address = asio::ip::make_address(config_.listen_address, ec);
    if (ec) {
        return make_error(ErrorCode::invalid_argument, "listen_address '{}' is not an IP address",
                          config_.listen_address);
    }
    const asio::ip::tcp::endpoint endpoint(address, config_.port);
    const auto failed = [&](std::string_view step) {
        return make_error(ErrorCode::unavailable, "cannot {} {}:{}: {}", step,
                          config_.listen_address, config_.port, ec.message());
    };
    if (acceptor_.open(endpoint.protocol(), ec); ec) {
        return failed("open a socket for");
    }
    // Restarting must not wait out TIME_WAIT connections of the previous run.
    if (acceptor_.set_option(asio::socket_base::reuse_address(true), ec); ec) {
        return failed("configure");
    }
    if (acceptor_.bind(endpoint, ec); ec) {
        return failed("bind");
    }
    if (acceptor_.listen(asio::socket_base::max_listen_connections, ec); ec) {
        return failed("listen on");
    }
    port_ = acceptor_.local_endpoint(ec).port();
    if (ec) {
        return failed("read the address of");
    }
    return {};
}

void Server::start() {
    {
        const std::scoped_lock lock(mu_);
        if (state_ != State::created) {
            return;
        }
        state_ = State::running;
        accept_loop_running_ = true;
    }
    work_.emplace(io_.get_executor());
    asio::co_spawn(accept_strand_, accept_loop(), [this](const std::exception_ptr& error) {
        if (error) {
            obs::log_error("accept_loop_failed", {});
        }
        const std::scoped_lock lock(mu_);
        accept_loop_running_ = false;
        idle_.notify_all();
    });
    threads_.reserve(config_.io_threads);
    for (std::size_t i = 0; i < config_.io_threads; ++i) {
        threads_.emplace_back([this] { run_io(); });
    }
    obs::log_info("server_listening", {{"address", config_.listen_address},
                                       {"port", port_},
                                       {"threads", config_.io_threads},
                                       {"tls", tls_ != nullptr},
                                       {"authentication", authenticating_}});
}

void Server::run_io() noexcept {
    // Sessions catch everything at their boundary, so an exception here is a
    // defect; log it and keep the loop serving the other sessions.
    for (;;) {
        try {
            io_.run();
            return;
        } catch (const std::exception& e) {
            obs::log_error("io_thread_exception", {{"what", e.what()}});
        } catch (...) {
            obs::log_error("io_thread_exception", {{"what", "unknown exception"}});
        }
    }
}

asio::awaitable<void> Server::accept_loop() {
    for (;;) {
        auto [ec, socket] = co_await acceptor_.async_accept(asio::make_strand(io_),
                                                            asio::as_tuple(asio::use_awaitable));
        if (!acceptor_.is_open() || ec == asio::error::operation_aborted) {
            co_return;  // stop() closed the acceptor
        }
        if (ec) {
            obs::log_warn("accept_failed", {{"error", ec.message()}});
            accept_backoff_.expires_after(kAcceptBackoff);
            asio::error_code ignored;
            co_await accept_backoff_.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
            continue;
        }
        counters_.accepted_connections.fetch_add(1, std::memory_order_relaxed);
        if (counters_.active_connections.load(std::memory_order_relaxed)
            >= config_.max_connections) {
            counters_.rejected_connections.fetch_add(1, std::memory_order_relaxed);
            start_rejection(std::move(socket));
            continue;
        }
        start_session(std::move(socket));
    }
}

void Server::start_session(asio::ip::tcp::socket socket) {
    std::uint64_t id = 0;
    {
        const std::scoped_lock lock(mu_);
        id = next_session_id_++;
    }
    counters_.active_connections.fetch_add(1, std::memory_order_relaxed);
    std::unique_ptr<Transport> transport =
        tls_ != nullptr
            ? std::unique_ptr<Transport>(std::make_unique<TlsTransport>(std::move(socket), *tls_))
            : std::make_unique<TcpTransport>(std::move(socket));
    std::shared_ptr<Session> session =
        Session::create(std::move(transport), environment_, [this, id] { session_finished(id); });
    {
        const std::scoped_lock lock(mu_);
        sessions_.emplace(id, session);
    }
    session->start();
}

void Server::session_finished(std::uint64_t id) {
    const std::scoped_lock lock(mu_);
    sessions_.erase(id);
    counters_.active_connections.fetch_sub(1, std::memory_order_relaxed);
    idle_.notify_all();
}

void Server::start_rejection(asio::ip::tcp::socket socket) {
    {
        const std::scoped_lock lock(mu_);
        // A TLS client could not read a plaintext Goodbye, and a handshake
        // just to refuse would cost more than the connection is worth.
        if (tls_ != nullptr || rejecting_ >= kMaxConcurrentRejections) {
            asio::error_code ignored;
            socket.close(ignored);
            return;
        }
        ++rejecting_;
    }
    const asio::any_io_executor executor = socket.get_executor();
    asio::co_spawn(executor, reject(std::move(socket)), [this](const std::exception_ptr&) {
        const std::scoped_lock lock(mu_);
        --rejecting_;
        idle_.notify_all();
    });
}

asio::awaitable<void> Server::reject(asio::ip::tcp::socket socket) {
    // Tell the peer why, without processing anything it sent. What it sends
    // while it reads the Goodbye is discarded, so that closing does not reset
    // the connection before the Goodbye arrives.
    asio::steady_timer deadline(socket.get_executor(), kRejectLinger);
    deadline.async_wait([&socket](const asio::error_code& ec) {
        if (!ec) {
            asio::error_code ignored;
            socket.close(ignored);
        }
    });
    Result<Bytes> goodbye = protocol::encode_frame(
        protocol::MessageType::goodbye, {.response = true}, 0,
        error_payload(make_error(ErrorCode::resource_exhausted,
                                 "the server is at its limit of {} connections",
                                 config_.max_connections)));
    asio::error_code ec;
    if (goodbye.ok()) {
        co_await asio::async_write(socket, asio::buffer(*goodbye),
                                   asio::redirect_error(asio::use_awaitable, ec));
    }
    if (!ec && goodbye.ok()) {
        socket.shutdown(asio::ip::tcp::socket::shutdown_send, ec);
        std::array<std::byte, 512> sink{};
        while (!ec) {
            co_await socket.async_read_some(asio::buffer(sink),
                                            asio::redirect_error(asio::use_awaitable, ec));
        }
    }
    // Cancelling completes the timer's handler with an error, so it never
    // touches the socket after this frame is gone.
    deadline.cancel();
    asio::error_code ignored;
    socket.close(ignored);
}

void Server::stop() {
    {
        const std::scoped_lock lock(mu_);
        if (state_ == State::stopped) {
            return;
        }
        const bool was_running = state_ == State::running;
        state_ = State::stopped;
        if (!was_running) {
            asio::error_code ignored;
            acceptor_.close(ignored);
            return;
        }
    }

    // 1. Stop accepting.
    asio::post(accept_strand_, [this] {
        asio::error_code ignored;
        acceptor_.close(ignored);
        accept_backoff_.cancel();
    });
    std::vector<std::shared_ptr<Session>> sessions;
    {
        std::unique_lock lock(mu_);
        idle_.wait(lock, [this] { return !accept_loop_running_; });
        for (const auto& [id, weak] : sessions_) {
            if (std::shared_ptr<Session> session = weak.lock()) {
                sessions.push_back(std::move(session));
            }
        }
    }

    // 2. Drain every session. Each holds itself alive until it has closed.
    for (const std::shared_ptr<Session>& session : sessions) {
        session->shutdown();
    }
    sessions.clear();

    // 3. Wait for all of them. Drains are bounded by drain_timeout, except for
    // broker operations that cannot be cancelled (publish, commit), which
    // complete with their storage I/O.
    {
        std::unique_lock lock(mu_);
        while (!idle_.wait_for(lock, config_.drain_timeout,
                               [this] { return sessions_.empty() && rejecting_ == 0; })) {
            obs::log_warn("server_drain_waiting", {{"sessions", sessions_.size()}});
        }
    }

    // 4. Nothing is left to run.
    work_.reset();
    io_.stop();
    for (std::thread& thread : threads_) {
        thread.join();
    }
    threads_.clear();
    obs::log_info("server_stopped", {{"port", port_}});
}

ServerStats Server::stats() const noexcept {
    const auto load = [](const auto& counter) { return counter.load(std::memory_order_relaxed); };
    return ServerStats{
        .active_connections = load(counters_.active_connections),
        .accepted_connections = load(counters_.accepted_connections),
        .rejected_connections = load(counters_.rejected_connections),
        .in_flight_requests = load(counters_.in_flight_requests),
        .outbound_bytes = load(counters_.outbound_bytes),
        .peak_session_outbound_bytes = load(counters_.peak_session_outbound_bytes),
        .peak_session_inbound_bytes = load(counters_.peak_session_inbound_bytes),
    };
}

void Server::collect_metrics(obs::MetricsWriter& out) const {
    dispatcher_.collect_metrics(out);
}

QuotaStats Server::quota_stats() const {
    return quotas_.stats();
}

void Server::replace_quota_policy(QuotaPolicy policy) {
    quotas_.replace_policy(std::move(policy));
}

}  // namespace rivet::server
