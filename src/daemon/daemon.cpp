#include "daemon/daemon.hpp"

#include <csignal>
#include <future>

#include <asio/ip/address.hpp>
#include <asio/signal_set.hpp>

#include "base/try.hpp"
#include "observability/log.hpp"

namespace rivet::daemon {

broker::BrokerConfig broker_config_from(const config::DaemonSettings& s) {
    broker::BrokerConfig c;
    c.data_dir = s.data_dir;
    c.create_data_dir = s.create_data_dir;
    c.storage_threads = s.storage_threads;
    c.catalog.snapshot_after_bytes = s.snapshot_after_bytes;
    c.groups.min_session_timeout = s.min_session_timeout;
    c.groups.max_session_timeout = s.max_session_timeout;
    c.groups.max_members_per_group = s.max_members_per_group;
    c.groups.max_groups = s.max_groups;
    c.partition.max_pending_appends = s.max_pending_appends_per_partition;
    c.partition.max_pending_bytes = s.max_pending_bytes_per_partition;
    c.partition.os_buffered_sync_interval = s.os_buffered_sync_interval;
    c.partition.maintenance_interval = s.maintenance_interval;
    c.record_limits.max_value_bytes = static_cast<std::uint32_t>(s.max_record_value_bytes);
    c.record_limits.max_key_bytes = static_cast<std::uint32_t>(s.max_record_key_bytes);
    c.record_limits.max_headers = static_cast<std::uint32_t>(s.max_headers_per_record);
    c.record_limits.max_metadata_bytes = static_cast<std::uint32_t>(s.max_record_metadata_bytes);
    c.record_limits.max_records = static_cast<std::uint32_t>(s.max_records_per_batch);
    c.record_limits.max_batch_bytes = record::BatchLimits::kMaxBatchBytesCap;
    c.max_fetch_wait = s.max_fetch_wait;
    return c;
}

catalog::TopicConfig topic_defaults_from(const config::DaemonSettings& s) {
    catalog::TopicConfig t;
    t.durability =
        catalog::parse_durability(s.default_durability).value_or(storage::Durability::fsync);
    t.retention_ms.reset();
    if (s.default_retention.count() > 0) {
        t.retention_ms = s.default_retention.count();
    }
    t.retention_bytes.reset();
    if (s.default_retention_bytes > 0) {
        t.retention_bytes = s.default_retention_bytes;
    }
    t.segment_bytes = s.default_segment_bytes;
    t.segment_ms = s.default_segment_age.count();
    t.max_batch_bytes = static_cast<std::uint32_t>(s.default_max_batch_bytes);
    return t;
}

Daemon::Daemon(Passkey, const config::DaemonSettings& settings)
    : settings_(settings), topic_defaults_(topic_defaults_from(settings)) {}

Result<std::unique_ptr<Daemon>> Daemon::start(const config::DaemonSettings& settings,
                                              const Clock& clock) {
    obs::LogLevel level = obs::LogLevel::info;
    if (obs::parse_log_level(settings.log_level, level)) {
        obs::logger().set_level(level);
    }
    RIVET_TRY(topic_defaults_from(settings).validate());
    auto daemon = std::make_unique<Daemon>(Passkey{}, settings);
    if (Status started = daemon->start_components(clock); !started.ok()) {
        daemon->stop();
        return std::move(started).error();
    }
    return daemon;
}

Status Daemon::start_components(const Clock& clock) {
    broker::BrokerRecovery recovery;
    Result<std::unique_ptr<broker::Broker>> opened =
        broker::Broker::open(broker_config_from(settings_), clock, recovery);
    if (!opened.ok()) {
        obs::log_error("startup_failed",
                       {{"error", opened.error().to_string()}, {"data_dir", settings_.data_dir}});
        return std::move(opened).error();
    }
    broker_ = std::move(opened).value();
    const catalog::CatalogRecovery& cat = recovery.catalog;
    obs::log_info("catalog_recovered", {{"incarnation", cat.incarnation},
                                        {"snapshot_loaded", cat.snapshot_loaded},
                                        {"entries_replayed", cat.entries_replayed},
                                        {"metadata_truncated_bytes", cat.log.truncated_bytes}});
    for (const std::string& note : cat.notes) {
        obs::log_warn("catalog_recovery_note", {{"note", note}});
    }
    for (const std::string& note : recovery.notes) {
        obs::log_warn("partition_recovery_note", {{"note", note}});
    }
    obs::log_info("partitions_recovered",
                  {{"opened", recovery.partitions_opened}, {"failed", recovery.partitions_failed}});
    broker_->start();

    metrics_.add_collector([this](obs::MetricsWriter& w) { broker_->collect_metrics(w); });

    admin_work_.emplace(asio::make_work_guard(admin_io_));
    admin_thread_ = std::thread([this] {
        // Handlers on this context do not throw; anything escaping is a bug
        // that must not be silently lost.
        try {
            admin_io_.run();
        } catch (const std::exception& e) {
            obs::log_error("admin_io_terminated", {{"error", e.what()}});
            std::abort();
        }
    });

    if (settings_.metrics_enabled) {
        asio::error_code ec;
        const asio::ip::address address =
            asio::ip::make_address(settings_.metrics_listen_address, ec);
        if (ec) {
            return make_error(ErrorCode::invalid_argument, "metrics.listen_address '{}': {}",
                              settings_.metrics_listen_address, ec.message());
        }
        http_ = std::make_unique<obs::HttpEndpoint>(
            admin_io_, obs::operational_handler(obs::OperationalHandlers{
                           .ready =
                               [this](std::string& reasons) {
                                   const broker::HealthReport h = broker_->health();
                                   for (const std::string& r : h.not_ready_reasons) {
                                       reasons += r;
                                       reasons += '\n';
                                   }
                                   return h.ready;
                               },
                           .metrics = [this] { return metrics_.render_prometheus(); }}));
        RIVET_TRY(http_->start(
            asio::ip::tcp::endpoint(address, static_cast<std::uint16_t>(settings_.metrics_port))));
        obs::log_info("metrics_listening",
                      {{"address", settings_.metrics_listen_address}, {"port", http_->port()}});
    }
    return {};
}

std::uint16_t Daemon::metrics_port() const noexcept {
    return http_ ? http_->port() : 0;
}

void Daemon::run_until_signal() {
    if (stopped_.load()) {
        return;
    }
    std::promise<int> signalled;
    std::future<int> got = signalled.get_future();
    asio::signal_set signals(admin_io_, SIGINT, SIGTERM);
    signals.async_wait([&signalled](const asio::error_code& ec, int signal) {
        signalled.set_value(ec ? 0 : signal);
    });
    const int signal = got.get();
    obs::log_info("shutdown_requested", {{"signal", signal}});
    stop();
}

void Daemon::stop() {
    if (stopped_.exchange(true)) {
        return;
    }
    if (http_) {
        http_->stop();
    }
    if (broker_) {
        broker_->shutdown();
    }
    admin_work_.reset();
    admin_io_.stop();
    if (admin_thread_.joinable()) {
        admin_thread_.join();
    }
    obs::log_info("shutdown_complete");
}

Daemon::~Daemon() {
    stop();
}

}  // namespace rivet::daemon
