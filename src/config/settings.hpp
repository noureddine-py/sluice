#pragma once

// rivetd's settings and the schema that defines them.
//
// Every option is declared exactly once, in the schema table in settings.cpp:
// name, type, default, accepted range and description. Parsing, validation,
// `rivetd --print-config-reference` and docs/reference/configuration.md
// (checked by a test) all derive from that table, so the documentation cannot
// drift from the code.
//
// Value syntax: integers are decimal; sizes accept B, KiB, MiB, GiB suffixes
// (e.g. 16MiB); durations accept ms, s, m, h, d suffixes (e.g. 30s); booleans
// are true/false; enums are one of the listed words.

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "config/config_file.hpp"

namespace rivet::config {

struct DaemonSettings {
    // [server]
    std::string listen_address;
    std::uint64_t port = 0;
    std::uint64_t io_threads = 0;
    std::uint64_t max_connections = 0;
    std::uint64_t max_in_flight_requests = 0;
    std::uint64_t max_payload_size = 0;
    std::uint64_t outbound_queue_bytes = 0;
    std::chrono::milliseconds handshake_timeout{};
    std::chrono::milliseconds idle_timeout{};
    std::chrono::milliseconds drain_timeout{};
    bool allow_insecure_remote = false;

    // [storage]
    std::string data_dir;
    bool create_data_dir = false;
    std::uint64_t storage_threads = 0;
    std::chrono::milliseconds os_buffered_sync_interval{};
    std::chrono::milliseconds maintenance_interval{};
    std::uint64_t recovery_checkpoint_bytes = 0;
    std::uint64_t snapshot_after_bytes = 0;
    std::uint64_t max_pending_appends_per_partition = 0;
    std::uint64_t max_pending_bytes_per_partition = 0;

    // [topic_defaults]
    std::string default_durability;
    std::chrono::milliseconds default_retention{};  // 0 = unlimited
    std::uint64_t default_retention_bytes = 0;      // 0 = unlimited
    std::uint64_t default_segment_bytes = 0;
    std::chrono::milliseconds default_segment_age{};
    std::uint64_t default_max_batch_bytes = 0;

    // [limits]
    std::uint64_t max_record_value_bytes = 0;
    std::uint64_t max_record_key_bytes = 0;
    std::uint64_t max_headers_per_record = 0;
    std::uint64_t max_record_metadata_bytes = 0;
    std::uint64_t max_records_per_batch = 0;
    std::chrono::milliseconds max_fetch_wait{};

    // [groups]
    std::chrono::milliseconds min_session_timeout{};
    std::chrono::milliseconds max_session_timeout{};
    std::uint64_t max_members_per_group = 0;
    std::uint64_t max_groups = 0;

    // [security]
    bool require_authentication = false;
    std::string credentials_file;
    std::string acl_file;
    std::string tls_certificate_file;
    std::string tls_private_key_file;
    std::uint64_t max_authentication_failures = 0;
    std::string audit_log;

    // [quotas]
    std::uint64_t publish_bytes_per_second = 0;  // 0 = unlimited
    std::uint64_t publish_burst_bytes = 0;
    std::chrono::milliseconds max_publish_delay{};
    std::uint64_t fetch_bytes_per_second = 0;  // 0 = unlimited
    std::uint64_t fetch_burst_bytes = 0;
    std::chrono::milliseconds max_fetch_delay{};
    std::uint64_t max_connections_per_principal = 0;  // 0 = unlimited
    std::string quota_policy_file;

    // [log]
    std::string log_level;

    // [metrics]
    bool metrics_enabled = false;
    std::string metrics_listen_address;
    std::uint64_t metrics_port = 0;
};

// Settings with every option at its documented default.
[[nodiscard]] DaemonSettings default_settings();

// Applies a parsed file over the defaults. Unknown keys, wrong types and
// out-of-range values fail with invalid_argument naming the key and line;
// cross-field rules (e.g. min <= max session timeout) are checked last.
[[nodiscard]] Result<DaemonSettings> load_settings(const std::vector<ConfigEntry>& entries);

// Parses `text` and loads it.
[[nodiscard]] Result<DaemonSettings> load_settings_text(std::string_view text);

// Verifies the schema itself: every default parses and lies within its own
// range, and keys are unique. Fails with internal naming the bad option.
[[nodiscard]] Status check_schema();

// Markdown reference for every option, generated from the schema.
[[nodiscard]] std::string configuration_reference();

// Value parsers, exposed for tests.
[[nodiscard]] Result<std::uint64_t> parse_size(std::string_view text);
[[nodiscard]] Result<std::chrono::milliseconds> parse_duration(std::string_view text);

}  // namespace rivet::config
