#pragma once

// Assembly of a running rivetd: settings -> broker, operational HTTP
// endpoint, signal handling and orderly shutdown. A library rather than code
// in main() so integration tests can run a complete daemon in-process.
//
// Shutdown order: stop accepting operational traffic, then shut the broker
// down (closing partitions, syncing os-buffered data), then join threads.

#include <atomic>
#include <future>
#include <memory>
#include <optional>
#include <thread>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/ssl/context.hpp>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "broker/broker.hpp"
#include "catalog/topic.hpp"
#include "config/settings.hpp"
#include "observability/http_endpoint.hpp"
#include "observability/metrics.hpp"
#include "server/server.hpp"

namespace rivet::daemon {

[[nodiscard]] broker::BrokerConfig broker_config_from(const config::DaemonSettings& settings);
[[nodiscard]] catalog::TopicConfig topic_defaults_from(const config::DaemonSettings& settings);
[[nodiscard]] server::ServerConfig server_config_from(const config::DaemonSettings& settings);

// A non-loopback listener needs TLS and authentication, unless plaintext or
// unauthenticated remote access is an explicit decision
// (server.allow_insecure_remote); invalid_argument otherwise.
[[nodiscard]] Status check_transport_policy(const config::DaemonSettings& settings);

class Daemon {
    struct Passkey {
        explicit Passkey() = default;
    };

  public:
    // Opens the data directory and starts every component. Logs the recovery
    // report. Fails if the broker cannot start or an endpoint cannot bind.
    [[nodiscard]] static Result<std::unique_ptr<Daemon>> start(
        const config::DaemonSettings& settings, const Clock& clock = system_clock());

    explicit Daemon(Passkey, const config::DaemonSettings& settings);
    Daemon(const Daemon&) = delete;
    Daemon& operator=(const Daemon&) = delete;
    ~Daemon();

    // Blocks until SIGINT or SIGTERM, then stops. Returns immediately if
    // stop() was already called.
    void run_until_signal();
    // Orderly shutdown; idempotent and safe from any thread except the
    // daemon's own I/O thread.
    void stop();

    // Rereads the credentials and ACL files and swaps them in; on any error
    // keeps the current ones. Runs on SIGHUP. A no-op without authentication.
    [[nodiscard]] Status reload_security();
    // Rereads quotas.policy_file and installs it for every session; on any
    // error keeps the current policy. Runs on SIGHUP, independently of
    // reload_security(). A no-op without a policy file.
    [[nodiscard]] Status reload_quota_policy();

    [[nodiscard]] broker::Broker& broker() noexcept { return *broker_; }
    [[nodiscard]] obs::MetricsRegistry& metrics() noexcept { return metrics_; }
    [[nodiscard]] std::uint16_t metrics_port() const noexcept;
    // The port client connections are accepted on.
    [[nodiscard]] std::uint16_t port() const noexcept;
    [[nodiscard]] const catalog::TopicConfig& topic_defaults() const noexcept {
        return topic_defaults_;
    }

  private:
    [[nodiscard]] Status start_components(const Clock& clock);
    [[nodiscard]] Status start_security(const Clock& clock);
    [[nodiscard]] Result<server::QuotaPolicy> load_quota_policy() const;
    void wait_for_reload();

    config::DaemonSettings settings_;
    catalog::TopicConfig topic_defaults_;
    obs::MetricsRegistry metrics_;
    asio::io_context admin_io_;
    // Installed when the daemon is constructed, before anything starts, so a
    // SIGINT/SIGTERM during startup is recorded instead of killing the
    // process with the default action.
    asio::signal_set signals_;
    std::promise<int> signal_received_;
    std::future<int> signal_future_;
    // SIGHUP reloads the credentials, ACL and quota policy files; installed
    // with signals_ so that it never terminates the process.
    asio::signal_set reload_signals_;
    std::optional<asio::executor_work_guard<asio::io_context::executor_type>> admin_work_;
    std::thread admin_thread_;
    std::unique_ptr<broker::Broker> broker_;
    // Declared before server_, which holds references to them.
    std::unique_ptr<server::TokenAuthenticator> authenticator_;
    std::unique_ptr<server::AclAuthorizer> authorizer_;
    std::unique_ptr<asio::ssl::context> tls_;
    std::unique_ptr<server::AuditLog> audit_;
    std::unique_ptr<server::Server> server_;
    std::unique_ptr<obs::HttpEndpoint> http_;
    std::atomic<bool> stopped_{false};
};

}  // namespace rivet::daemon
