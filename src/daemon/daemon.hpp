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

// Plaintext on a non-loopback address must be an explicit decision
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
    std::optional<asio::executor_work_guard<asio::io_context::executor_type>> admin_work_;
    std::thread admin_thread_;
    std::unique_ptr<broker::Broker> broker_;
    std::unique_ptr<server::Server> server_;
    std::unique_ptr<obs::HttpEndpoint> http_;
    std::atomic<bool> stopped_{false};
};

}  // namespace rivet::daemon
