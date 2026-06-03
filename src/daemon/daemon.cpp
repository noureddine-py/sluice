#include "daemon/daemon.hpp"

#include <csignal>
#include <filesystem>
#include <format>
#include <future>

#include <asio/ip/address.hpp>
#include <asio/signal_set.hpp>

#include "base/try.hpp"
#include "io/file_system.hpp"
#include "observability/log.hpp"
#include "security/acl.hpp"
#include "security/credentials.hpp"
#include "security/tls.hpp"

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
    c.partition.checkpoint_bytes = s.recovery_checkpoint_bytes;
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

server::ServerConfig server_config_from(const config::DaemonSettings& s) {
    server::ServerConfig c;
    c.listen_address = s.listen_address;
    c.port = static_cast<std::uint16_t>(s.port);
    c.io_threads = s.io_threads;
    c.max_connections = s.max_connections;
    c.handshake_timeout = s.handshake_timeout;
    c.idle_timeout = s.idle_timeout;
    c.max_in_flight_requests = static_cast<std::uint32_t>(s.max_in_flight_requests);
    c.max_payload_size = static_cast<std::uint32_t>(s.max_payload_size);
    c.max_outbound_bytes = s.outbound_queue_bytes;
    c.drain_timeout = s.drain_timeout;
    c.topic_defaults = topic_defaults_from(s);
    c.max_authentication_failures = static_cast<std::uint32_t>(s.max_authentication_failures);
    c.quotas = server::QuotaConfig{
        .publish_bytes_per_second = s.publish_bytes_per_second,
        .publish_burst_bytes = s.publish_burst_bytes,
        .max_publish_delay = s.max_publish_delay,
        .fetch_bytes_per_second = s.fetch_bytes_per_second,
        .fetch_burst_bytes = s.fetch_burst_bytes,
        .max_fetch_delay = s.max_fetch_delay,
        .max_connections_per_principal = s.max_connections_per_principal,
        .policy = {},  // loaded from quotas.policy_file at start
    };
    return c;
}

Status check_transport_policy(const config::DaemonSettings& s) {
    asio::error_code ec;
    const asio::ip::address address = asio::ip::make_address(s.listen_address, ec);
    if (ec) {
        return make_error(ErrorCode::invalid_argument, "server.listen_address '{}': {}",
                          s.listen_address, ec.message());
    }
    const bool secured = !s.tls_certificate_file.empty() && s.require_authentication;
    if (!address.is_loopback() && !secured && !s.allow_insecure_remote) {
        return make_error(ErrorCode::invalid_argument,
                          "server.listen_address {} is not a loopback address; remote clients "
                          "need TLS (security.tls_certificate_file and tls_private_key_file) and "
                          "authentication (security.require_authentication). Set "
                          "server.allow_insecure_remote = true only for development on a "
                          "trusted network",
                          s.listen_address);
    }
    return {};
}

namespace {

template <typename Policy>
Result<Policy> load_policy_file(const std::string& path, std::string_view what) {
    Result<Bytes> bytes = io::read_file(io::posix_file_system(), path, config::kMaxConfigBytes);
    if (!bytes.ok()) {
        return with_context(std::move(bytes).error(), std::format("{} {}", what, path));
    }
    Result<Policy> parsed = Policy::parse(as_string_view(*bytes));
    if (!parsed.ok()) {
        return with_context(std::move(parsed).error(), std::format("{} {}", what, path));
    }
    return parsed;
}

}  // namespace

Daemon::Daemon(Passkey, const config::DaemonSettings& settings)
    : settings_(settings),
      topic_defaults_(topic_defaults_from(settings)),
      signals_(admin_io_, SIGINT, SIGTERM),
      signal_future_(signal_received_.get_future()),
      reload_signals_(admin_io_, SIGHUP) {
    signals_.async_wait([this](const asio::error_code& ec, int signal) {
        signal_received_.set_value(ec ? 0 : signal);
    });
    wait_for_reload();
}

void Daemon::wait_for_reload() {
    reload_signals_.async_wait([this](const asio::error_code& ec, int /*signal*/) {
        if (ec) {
            return;  // cancelled by stop()
        }
        // Independent: a mistake in one file keeps only that one as it was.
        // The audit log is reopened first, so the reloads below are recorded
        // in the new file after a rotation.
        if (audit_) {
            if (Status reopened = audit_->reopen(); !reopened.ok()) {
                obs::log_error("audit_reopen_failed",
                               {{"error", reopened.error().to_string()},
                                {"action", "kept writing to the open file"}});
                // Into the file still open, which an operator reads anyway.
                audit_->record("audit_reopen_failed", {{"error", reopened.error().to_string()}});
            }
        }
        if (Status reloaded = reload_security(); !reloaded.ok()) {
            obs::log_error("security_reload_failed", {{"error", reloaded.error().to_string()},
                                                      {"action", "kept the current files"}});
        }
        if (Status reloaded = reload_quota_policy(); !reloaded.ok()) {
            obs::log_error("quota_policy_reload_failed", {{"error", reloaded.error().to_string()},
                                                          {"action", "kept the current policy"}});
        }
        wait_for_reload();
    });
}

Status Daemon::start_security(const Clock& clock) {
    if (settings_.require_authentication) {
        RIVET_ASSIGN_OR_RETURN(security::CredentialSet credentials,
                               load_policy_file<security::CredentialSet>(settings_.credentials_file,
                                                                         "credentials file"));
        RIVET_ASSIGN_OR_RETURN(security::AclSet acl,
                               load_policy_file<security::AclSet>(settings_.acl_file, "ACL file"));
        obs::log_info("security_loaded",
                      {{"credentials", credentials.size()}, {"acl_principals", acl.principals()}});
        authenticator_ =
            std::make_unique<server::TokenAuthenticator>(std::move(credentials), clock);
        authorizer_ = std::make_unique<server::AclAuthorizer>(std::move(acl));
    } else {
        obs::log_warn("development_mode",
                      {{"reason",
                        "security.require_authentication is false: every client acts "
                        "as 'anonymous' with full access"}});
    }
    if (!settings_.tls_certificate_file.empty()) {
        std::error_code ec;
        const auto permissions =
            std::filesystem::status(settings_.tls_private_key_file, ec).permissions();
        using std::filesystem::perms;
        if (!ec && (permissions & (perms::group_read | perms::others_read)) != perms::none) {
            obs::log_warn("tls_key_readable",
                          {{"file", settings_.tls_private_key_file},
                           {"reason", "the private key is readable by other users"}});
        }
        RIVET_ASSIGN_OR_RETURN(tls_,
                               security::make_server_tls_context(settings_.tls_certificate_file,
                                                                 settings_.tls_private_key_file));
    }
    return {};
}

Status Daemon::reload_security() {
    if (!authenticator_ || !authorizer_) {
        return {};
    }
    // Both files are parsed before either is installed, so a mistake in one
    // leaves both as they were.
    Result<security::CredentialSet> loaded_credentials =
        load_policy_file<security::CredentialSet>(settings_.credentials_file, "credentials file");
    Result<security::AclSet> loaded_acl =
        load_policy_file<security::AclSet>(settings_.acl_file, "ACL file");
    if (!loaded_credentials.ok() || !loaded_acl.ok()) {
        Error error = !loaded_credentials.ok() ? std::move(loaded_credentials).error()
                                               : std::move(loaded_acl).error();
        if (audit_) {
            audit_->record("security_reload_failed", {{"error", error.to_string()}});
        }
        return error;
    }
    security::CredentialSet credentials = std::move(loaded_credentials).value();
    security::AclSet acl = std::move(loaded_acl).value();
    const std::size_t credential_count = credentials.size();
    const std::size_t principal_count = acl.principals();
    // Grants first: a principal added to both files has its grants before it
    // can log in, and one removed from both can no longer log in once its
    // credential is gone. Each swap is atomic.
    authorizer_->replace(std::move(acl));
    authenticator_->replace(std::move(credentials));
    obs::log_info("security_reloaded",
                  {{"credentials", credential_count}, {"acl_principals", principal_count}});
    if (audit_) {
        audit_->record("security_reloaded",
                       {{"credentials", credential_count}, {"acl_principals", principal_count}});
    }
    return {};
}

Result<server::QuotaPolicy> Daemon::load_quota_policy() const {
    if (settings_.quota_policy_file.empty()) {
        return server::QuotaPolicy{};
    }
    return load_policy_file<server::QuotaPolicy>(settings_.quota_policy_file, "quota policy file");
}

Status Daemon::reload_quota_policy() {
    if (settings_.quota_policy_file.empty() || !server_) {
        return {};
    }
    Result<server::QuotaPolicy> policy = load_quota_policy();
    if (!policy.ok()) {
        if (audit_) {
            audit_->record("quota_policy_reload_failed", {{"error", policy.error().to_string()}});
        }
        return std::move(policy).error();
    }
    const std::size_t rules = policy->rules();
    server_->replace_quota_policy(std::move(policy).value());
    obs::log_info("quota_policy_reloaded", {{"rules", rules}});
    if (audit_) {
        audit_->record("quota_policy_reloaded", {{"rules", rules}});
    }
    return {};
}

Result<std::unique_ptr<Daemon>> Daemon::start(const config::DaemonSettings& settings,
                                              const Clock& clock) {
    obs::LogLevel level = obs::LogLevel::info;
    if (obs::parse_log_level(settings.log_level, level)) {
        obs::logger().set_level(level);
    }
    RIVET_TRY(topic_defaults_from(settings).validate());
    RIVET_TRY(check_transport_policy(settings));
    RIVET_TRY(server_config_from(settings).validate());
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
                  {{"opened", recovery.partitions_opened},
                   {"failed", recovery.partitions_failed},
                   {"from_checkpoint", recovery.partitions_from_checkpoint},
                   {"active_bytes_scanned", recovery.active_bytes_scanned}});
    broker_->start();

    RIVET_TRY(start_security(clock));
    if (!settings_.audit_log.empty()) {
        RIVET_ASSIGN_OR_RETURN(audit_, server::AuditLog::open(settings_.audit_log, clock));
        audit_->record("audit_started", {{"version", server::kServerVersion},
                                         {"authentication", authenticator_ != nullptr}});
    }
    server::ServerConfig server_config = server_config_from(settings_);
    RIVET_ASSIGN_OR_RETURN(server_config.quotas.policy, load_quota_policy());
    if (!settings_.quota_policy_file.empty()) {
        obs::log_info("quota_policy_loaded", {{"rules", server_config.quotas.policy.rules()}});
    }
    RIVET_ASSIGN_OR_RETURN(server_, server::Server::create(server_config, *broker_,
                                                           {.authenticator = authenticator_.get(),
                                                            .authorizer = authorizer_.get(),
                                                            .tls = tls_.get(),
                                                            .audit = audit_.get()}));
    server_->start();
    const bool secured = tls_ && authenticator_;
    if (!asio::ip::make_address(settings_.listen_address).is_loopback() && !secured) {
        obs::log_warn("insecure_remote_listener",
                      {{"address", settings_.listen_address},
                       {"reason",
                        "allow_insecure_remote is set; traffic is unencrypted or "
                        "unauthenticated"}});
    }
    metrics_.add_collector([this](obs::MetricsWriter& w) {
        broker_->collect_metrics(w);
        const server::ServerStats s = server_->stats();
        w.gauge("rivet_connections_active", "Open client connections", {},
                static_cast<double>(s.active_connections));
        w.counter("rivet_connections_accepted_total", "Client connections accepted", {},
                  static_cast<double>(s.accepted_connections));
        w.counter("rivet_connections_rejected_total",
                  "Connections turned away at the connection limit", {},
                  static_cast<double>(s.rejected_connections));
        w.gauge("rivet_requests_in_flight", "Requests being processed", {},
                static_cast<double>(s.in_flight_requests));
        w.gauge("rivet_outbound_queued_bytes", "Response bytes queued across connections", {},
                static_cast<double>(s.outbound_bytes));

        const server::QuotaStats q = server_->quota_stats();
        const auto seconds = [](std::chrono::nanoseconds d) {
            return std::chrono::duration<double>(d).count();
        };
        w.counter("rivet_quota_delayed_total", "Requests held to stay within a quota",
                  {{"request", "publish"}}, static_cast<double>(q.publishes_delayed));
        w.counter("rivet_quota_delayed_total", "Requests held to stay within a quota",
                  {{"request", "fetch"}}, static_cast<double>(q.fetches_delayed));
        w.counter("rivet_quota_delay_seconds_total", "Time requests were held by quotas",
                  {{"request", "publish"}}, seconds(q.publish_delay));
        w.counter("rivet_quota_delay_seconds_total", "Time requests were held by quotas",
                  {{"request", "fetch"}}, seconds(q.fetch_delay));
        w.counter("rivet_quota_throttled_total",
                  "Publishes refused with throttled, by the quota that refused them",
                  {{"quota", "principal"}},
                  static_cast<double>(q.publishes_throttled_by_principal));
        w.counter("rivet_quota_throttled_total",
                  "Publishes refused with throttled, by the quota that refused them",
                  {{"quota", "topic"}}, static_cast<double>(q.publishes_throttled_by_topic));
        w.counter("rivet_quota_fetch_budget_cut_total", "Fetches whose byte budget a quota reduced",
                  {}, static_cast<double>(q.fetches_cut));
        w.gauge("rivet_quota_policy_rules", "Rules in the quota policy in force", {},
                static_cast<double>(q.policy_rules));
        w.gauge("rivet_quota_buckets", "Quota buckets in use", {}, static_cast<double>(q.buckets));
        server_->collect_metrics(w);
        if (audit_) {
            const server::AuditStats a = audit_->stats();
            w.counter("rivet_audit_events_total", "Lines written to the audit log", {},
                      static_cast<double>(a.events));
            w.counter("rivet_audit_write_failures_total", "Audit events that could not be written",
                      {}, static_cast<double>(a.write_failures));
        }
    });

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

std::uint16_t Daemon::port() const noexcept {
    return server_ ? server_->port() : 0;
}

std::uint16_t Daemon::metrics_port() const noexcept {
    return http_ ? http_->port() : 0;
}

void Daemon::run_until_signal() {
    if (stopped_.load()) {
        return;
    }
    const int signal = signal_future_.get();
    obs::log_info("shutdown_requested", {{"signal", signal}});
    stop();
}

void Daemon::stop() {
    if (stopped_.exchange(true)) {
        return;
    }
    asio::post(admin_io_, [this] {
        asio::error_code ignored;
        signals_.cancel(ignored);
        reload_signals_.cancel(ignored);
    });
    if (http_) {
        http_->stop();
    }
    // Sessions drain first (in-flight requests complete or fail, clients get
    // Goodbye), then the broker closes partitions.
    if (server_) {
        server_->stop();
    }
    if (broker_) {
        broker_->shutdown();
    }
    admin_work_.reset();
    admin_io_.stop();
    if (admin_thread_.joinable()) {
        admin_thread_.join();
    }
    if (audit_) {
        // Its absence at the end of a file means a crash or a cut file.
        audit_->record("audit_stopped", {{"reason", "orderly shutdown"}});
    }
    obs::log_info("shutdown_complete");
}

Daemon::~Daemon() {
    stop();
}

}  // namespace rivet::daemon
