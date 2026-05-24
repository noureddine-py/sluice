#pragma once

// The network server: a TCP listener, the sessions it accepts, and the I/O
// threads that run them (docs/contracts/wire-protocol.md).
//
// Threading: io_threads threads run one io_context. The accept loop runs on
// its own strand and each session on another, so a session's state is never
// touched concurrently. `mu_` guards the session registry and the lifecycle
// state; it is never held while waiting on anything but `idle_`.
//
// Lifecycle: create() binds and listens; start() begins accepting; stop()
// stops accepting, drains every session (each answers or fails its in-flight
// requests within drain_timeout, then sends Goodbye unavailable), waits for
// them all to finish, and joins the threads. No thread is ever detached. The
// broker must outlive the server and must be shut down only after stop().

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include <asio/awaitable.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>

#include <rivet/error.hpp>

#include "broker/broker.hpp"
#include "server/access_control.hpp"
#include "server/dispatcher.hpp"
#include "server/quotas.hpp"
#include "server/server_config.hpp"
#include "server/session.hpp"

namespace rivet::server {

struct ServerStats {
    std::size_t active_connections = 0;
    std::uint64_t accepted_connections = 0;
    // Turned away at the connection limit (included in accepted_connections).
    std::uint64_t rejected_connections = 0;
    std::size_t in_flight_requests = 0;
    // Response bytes queued across all sessions now.
    std::size_t outbound_bytes = 0;
    // The most response bytes any one session has had queued.
    std::size_t peak_session_outbound_bytes = 0;
    // The most payload storage any one session's frame decoder has held.
    std::size_t peak_session_inbound_bytes = 0;
};

// How the server authenticates and authorizes. Every pointer may be null;
// the defaults are the open implementations of development mode. Whatever
// is given must outlive the server.
struct ServerSecurity {
    const Authenticator* authenticator = nullptr;  // null: NoAuthentication
    const Authorizer* authorizer = nullptr;        // null: AllowAll
    asio::ssl::context* tls = nullptr;             // null: plaintext TCP
    AuditSink* audit = nullptr;                    // null: no audit log
};

class Server {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Validates the configuration, binds and listens.
    [[nodiscard]] static Result<std::unique_ptr<Server>> create(const ServerConfig& config,
                                                                broker::Broker& broker,
                                                                ServerSecurity security = {});

    Server(Passkey, const ServerConfig& config, broker::Broker& broker, ServerSecurity security);
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;
    ~Server();

    // Starts the I/O threads and the accept loop. Once only.
    void start();
    // Idempotent; blocks until every session has finished and the threads are
    // joined. Must not be called from an I/O thread.
    void stop();

    // The port bound, which is the configured one unless that was 0.
    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] ServerStats stats() const noexcept;
    [[nodiscard]] QuotaStats quota_stats() const;
    // Request latency histograms (Dispatcher::collect_metrics).
    void collect_metrics(obs::MetricsWriter& out) const;
    // Installs a new quota policy for every session at once (quotas.hpp).
    void replace_quota_policy(QuotaPolicy policy);

  private:
    enum class State : std::uint8_t { created, running, stopped };

    [[nodiscard]] Status listen();
    [[nodiscard]] asio::awaitable<void> accept_loop();
    void start_session(asio::ip::tcp::socket socket);
    void start_rejection(asio::ip::tcp::socket socket);
    [[nodiscard]] asio::awaitable<void> reject(asio::ip::tcp::socket socket);
    void session_finished(std::uint64_t id);
    void run_io() noexcept;

    const ServerConfig config_;
    const Authenticator& authenticator_;
    const Authorizer& authorizer_;
    const bool authenticating_;  // a real authenticator, not NoAuthentication
    asio::ssl::context* tls_;
    asio::io_context io_;
    asio::strand<asio::io_context::executor_type> accept_strand_;
    asio::ip::tcp::acceptor acceptor_;   // used on accept_strand_
    asio::steady_timer accept_backoff_;  // used on accept_strand_
    QuotaManager quotas_;
    Dispatcher dispatcher_;
    ServerCounters counters_;
    SessionEnvironment environment_;
    std::uint16_t port_ = 0;

    mutable std::mutex mu_;
    std::condition_variable idle_;  // a session, a rejection or the accept loop finished
    State state_ = State::created;
    bool accept_loop_running_ = false;
    std::size_t rejecting_ = 0;
    std::uint64_t next_session_id_ = 1;
    std::map<std::uint64_t, std::weak_ptr<Session>> sessions_;

    std::optional<asio::executor_work_guard<asio::io_context::executor_type>> work_;
    std::vector<std::thread> threads_;
};

}  // namespace rivet::server
