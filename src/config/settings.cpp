#include "config/settings.hpp"

#include <array>
#include <charconv>
#include <format>
#include <map>
#include <span>
#include <variant>

#include "base/checked.hpp"
#include "base/try.hpp"

namespace rivet::config {
namespace {

using std::chrono::milliseconds;
constexpr std::uint64_t KiB = 1024;
constexpr std::uint64_t MiB = 1024 * KiB;
constexpr std::uint64_t GiB = 1024 * MiB;
constexpr std::int64_t kDay = 24LL * 3600 * 1000;

enum class Kind : std::uint8_t { string, boolean, integer, size, duration, choice };

struct Option {
    std::string_view key;  // "section.name"
    Kind kind;
    std::variant<std::string DaemonSettings::*, bool DaemonSettings::*,
                 std::uint64_t DaemonSettings::*, milliseconds DaemonSettings::*>
        member;
    std::string_view default_value;  // in file syntax
    std::uint64_t min = 0;           // integer/size: value; duration: milliseconds
    std::uint64_t max = 0;
    std::string_view choices;  // choice: '|'-separated
    std::string_view description;
    // An empty default means "not set" rather than "required".
    bool optional = false;
};

// The single declaration of every option. Order is the order of the
// generated reference. Defaults are written in file syntax and parsed by the
// same code as user input, so a default that violates its own range fails
// the schema test.
const std::array kOptions = {
    // ---- server
    Option{"server.listen_address", Kind::string, &DaemonSettings::listen_address, "127.0.0.1", 0,
           0, "",
           "Address to listen on. Anything other than a loopback address requires TLS and "
           "require_authentication, or allow_insecure_remote = true."},
    Option{"server.port", Kind::integer, &DaemonSettings::port, "7480", 0, 65535, "",
           "TCP port. 0 picks a free port (useful for tests; the chosen port is logged)."},
    Option{"server.io_threads", Kind::integer, &DaemonSettings::io_threads, "2", 1, 256, "",
           "Threads running network I/O and request dispatch."},
    Option{"server.max_connections", Kind::integer, &DaemonSettings::max_connections, "1024", 1,
           100'000, "", "Connections accepted at once; excess connections are refused."},
    Option{"server.max_in_flight_requests", Kind::integer, &DaemonSettings::max_in_flight_requests,
           "32", 1, 4096, "",
           "Outstanding requests per connection. Beyond this the server stops reading the "
           "connection until responses complete."},
    Option{"server.max_payload_size", Kind::size, &DaemonSettings::max_payload_size, "16MiB",
           64 * KiB, 64 * MiB, "",
           "Largest request payload accepted, advertised to clients in Hello."},
    Option{"server.outbound_queue_bytes", Kind::size, &DaemonSettings::outbound_queue_bytes, "8MiB",
           64 * KiB, 1 * GiB, "",
           "Response bytes queued per connection before the server stops reading from it "
           "(bounds memory used by slow consumers)."},
    Option{"server.handshake_timeout", Kind::duration, &DaemonSettings::handshake_timeout, "10s",
           100, 300'000, "", "Time a new connection has to complete Hello."},
    Option{"server.idle_timeout", Kind::duration, &DaemonSettings::idle_timeout, "10m", 1'000,
           static_cast<std::uint64_t>(kDay), "",
           "A connection with no request in flight and no traffic for this long is closed."},
    Option{"server.drain_timeout", Kind::duration, &DaemonSettings::drain_timeout, "5s", 0, 300'000,
           "", "How long orderly shutdown waits for in-flight requests."},
    Option{"server.allow_insecure_remote", Kind::boolean, &DaemonSettings::allow_insecure_remote,
           "false", 0, 0, "",
           "Permit a non-loopback listener without TLS or without authentication. Development "
           "only; never a supported production configuration."},
    // ---- storage
    Option{"storage.data_dir", Kind::string, &DaemonSettings::data_dir, "", 0, 0, "",
           "Data directory. Required. Must be on a local Linux filesystem (ext4 or XFS)."},
    Option{"storage.create_data_dir", Kind::boolean, &DaemonSettings::create_data_dir, "false", 0,
           0, "", "Initialise data_dir if it does not exist or is empty."},
    Option{"storage.storage_threads", Kind::integer, &DaemonSettings::storage_threads, "4", 1, 256,
           "", "Threads for blocking disk work (appends, syncs, reads, retention)."},
    Option{"storage.os_buffered_sync_interval", Kind::duration,
           &DaemonSettings::os_buffered_sync_interval, "1s", 10, 3'600'000, "",
           "Background sync period for os-buffered topics: their maximum loss window on an OS "
           "crash."},
    Option{"storage.maintenance_interval", Kind::duration, &DaemonSettings::maintenance_interval,
           "10s", 100, 3'600'000, "", "How often segment rolling and retention run."},
    Option{"storage.recovery_checkpoint_bytes", Kind::size,
           &DaemonSettings::recovery_checkpoint_bytes, "8MiB", 0, 1 * GiB, "",
           "Durable bytes appended to a partition's active segment between recovery checkpoints, "
           "which bound how much of it startup scans after a crash (checked every "
           "maintenance_interval; also written on shutdown). 0 disables them."},
    Option{"storage.snapshot_after_bytes", Kind::size, &DaemonSettings::snapshot_after_bytes,
           "8MiB", 64 * KiB, 1 * GiB, "",
           "Metadata-log volume after which the catalog snapshots and compacts."},
    Option{"storage.max_pending_appends_per_partition", Kind::integer,
           &DaemonSettings::max_pending_appends_per_partition, "1024", 1, 1'000'000, "",
           "Appends queued per partition before publishes fail with resource_exhausted."},
    Option{"storage.max_pending_bytes_per_partition", Kind::size,
           &DaemonSettings::max_pending_bytes_per_partition, "128MiB", 1 * MiB, 16 * GiB, "",
           "Batch bytes queued per partition before publishes fail with resource_exhausted."},
    // ---- topic defaults
    Option{"topic_defaults.durability", Kind::choice, &DaemonSettings::default_durability, "fsync",
           0, 0, "fsync|os-buffered",
           "Acknowledgement level for topics created without one (delivery.md section 4)."},
    Option{"topic_defaults.retention", Kind::duration, &DaemonSettings::default_retention, "7d", 0,
           static_cast<std::uint64_t>(3650 * kDay), "",
           "Time-based retention for new topics; 0 keeps data indefinitely."},
    Option{"topic_defaults.retention_bytes", Kind::size, &DaemonSettings::default_retention_bytes,
           "0", 0, 1ULL << 50U, "",
           "Size-based retention per partition for new topics; 0 means unlimited."},
    Option{"topic_defaults.segment_bytes", Kind::size, &DaemonSettings::default_segment_bytes,
           "64MiB", 1 * MiB, 1 * GiB, "", "Segment size for new topics."},
    Option{"topic_defaults.segment_age", Kind::duration, &DaemonSettings::default_segment_age, "7d",
           60'000, static_cast<std::uint64_t>(3650 * kDay), "",
           "Age after which an active segment is rolled, for new topics."},
    Option{"topic_defaults.max_batch_bytes", Kind::size, &DaemonSettings::default_max_batch_bytes,
           "4MiB", 1 * KiB, 64 * MiB, "", "Largest accepted batch for new topics."},
    // ---- limits
    Option{"limits.max_record_value_bytes", Kind::size, &DaemonSettings::max_record_value_bytes,
           "1MiB", 1, 16 * MiB, "", "Largest record value."},
    Option{"limits.max_record_key_bytes", Kind::size, &DaemonSettings::max_record_key_bytes, "4KiB",
           1, 65535, "", "Largest record key."},
    Option{"limits.max_headers_per_record", Kind::integer, &DaemonSettings::max_headers_per_record,
           "32", 1, 1024, "", "Most headers on one record."},
    Option{"limits.max_record_metadata_bytes", Kind::size,
           &DaemonSettings::max_record_metadata_bytes, "16KiB", 1, 1 * MiB, "",
           "Largest key plus headers on one record."},
    Option{"limits.max_records_per_batch", Kind::integer, &DaemonSettings::max_records_per_batch,
           "10000", 1, 1'000'000, "", "Most records in one batch."},
    Option{"limits.max_fetch_wait", Kind::duration, &DaemonSettings::max_fetch_wait, "30s", 0,
           30'000, "", "Longest a fetch may wait for data (requests asking for more are capped)."},
    // ---- groups
    Option{"groups.min_session_timeout", Kind::duration, &DaemonSettings::min_session_timeout, "1s",
           100, 300'000, "", "Shortest session timeout a member may request."},
    Option{"groups.max_session_timeout", Kind::duration, &DaemonSettings::max_session_timeout, "5m",
           100, 3'600'000, "", "Longest session timeout a member may request."},
    Option{"groups.max_members_per_group", Kind::integer, &DaemonSettings::max_members_per_group,
           "1000", 1, 100'000, "", "Members per consumer group."},
    Option{"groups.max_groups", Kind::integer, &DaemonSettings::max_groups, "10000", 1, 1'000'000,
           "", "Consumer groups with live members."},
    // ---- security
    Option{"security.require_authentication", Kind::boolean,
           &DaemonSettings::require_authentication, "false", 0, 0, "",
           "Require every connection to authenticate with a token and check each request "
           "against the ACL file. When false the server runs in development mode: every client "
           "acts as 'anonymous' with full access, and the startup log says so."},
    Option{"security.credentials_file", Kind::string, &DaemonSettings::credentials_file, "", 0, 0,
           "",
           "File of SHA-256 token digests per principal (rivetd --generate-credential prints "
           "entries). Required with require_authentication; reread on SIGHUP.",
           true},
    Option{"security.acl_file", Kind::string, &DaemonSettings::acl_file, "", 0, 0, "",
           "File granting operations on topics, groups and the cluster per principal; anything "
           "not granted is denied. Required with require_authentication; reread on SIGHUP.",
           true},
    Option{"security.tls_certificate_file", Kind::string, &DaemonSettings::tls_certificate_file, "",
           0, 0, "",
           "PEM certificate chain (server certificate first). With tls_private_key_file, clients "
           "must connect with TLS 1.2 or later.",
           true},
    Option{"security.tls_private_key_file", Kind::string, &DaemonSettings::tls_private_key_file, "",
           0, 0, "", "PEM private key of the TLS certificate. Keep it readable only by rivetd.",
           true},
    Option{"security.max_authentication_failures", Kind::integer,
           &DaemonSettings::max_authentication_failures, "5", 1, 100, "",
           "Failed Authenticate requests after which a connection is closed."},
    Option{"security.audit_log", Kind::string, &DaemonSettings::audit_log, "", 0, 0, "",
           "File that receives one line per authentication, permission denial and "
           "administrative request, with its outcome (src/server/audit.hpp); reopened on SIGHUP "
           "for rotation. Empty: no audit log.",
           true},
    // ---- quotas
    Option{"quotas.publish_bytes_per_second", Kind::size, &DaemonSettings::publish_bytes_per_second,
           "0", 0, 16 * GiB, "",
           "Publish bytes per second per principal, across its connections, for principals the "
           "policy file does not name; 0 is unlimited. A publish over the rate is delayed, or "
           "fails with throttled if the delay would exceed max_publish_delay."},
    Option{"quotas.publish_burst_bytes", Kind::size, &DaemonSettings::publish_burst_bytes, "16MiB",
           64 * KiB, 16 * GiB, "",
           "Bytes a principal may publish at once before the rate applies."},
    Option{"quotas.max_publish_delay", Kind::duration, &DaemonSettings::max_publish_delay, "1s", 0,
           60'000, "", "Longest a publish is delayed to respect the rate before failing instead."},
    Option{"quotas.fetch_bytes_per_second", Kind::size, &DaemonSettings::fetch_bytes_per_second,
           "0", 0, 16 * GiB, "",
           "Fetch bytes per second per principal, across its connections, for principals the "
           "policy file does not name; 0 is unlimited. A fetch over the rate is never refused: "
           "it waits, at most max_fetch_delay, and returns less."},
    Option{"quotas.fetch_burst_bytes", Kind::size, &DaemonSettings::fetch_burst_bytes, "16MiB",
           64 * KiB, 16 * GiB, "", "Bytes a principal may fetch at once before the rate applies."},
    Option{"quotas.max_fetch_delay", Kind::duration, &DaemonSettings::max_fetch_delay, "1s", 0,
           60'000, "",
           "Longest a fetch waits for its quotas. Keep it well below clients' request timeouts."},
    Option{"quotas.policy_file", Kind::string, &DaemonSettings::quota_policy_file, "", 0, 0, "",
           "Per-topic publish and fetch rates and per-principal overrides, one rule per line "
           "(docs/operations/runbooks.md, \"Throttled clients\"); reread on SIGHUP. Applies with "
           "or without require_authentication.",
           true},
    Option{"quotas.max_connections_per_principal", Kind::integer,
           &DaemonSettings::max_connections_per_principal, "0", 0, 100'000, "",
           "Connections one principal may hold at once; 0 is unlimited. In development mode "
           "every connection is 'anonymous', so this limits them all."},
    // ---- log
    Option{"log.level", Kind::choice, &DaemonSettings::log_level, "info", 0, 0,
           "debug|info|warn|error", "Minimum level written to stderr."},
    // ---- metrics
    Option{"metrics.enabled", Kind::boolean, &DaemonSettings::metrics_enabled, "true", 0, 0, "",
           "Serve /metrics, /livez and /readyz over HTTP."},
    Option{"metrics.listen_address", Kind::string, &DaemonSettings::metrics_listen_address,
           "127.0.0.1", 0, 0, "",
           "Address for the operational HTTP endpoint. It has no authentication; keep it on "
           "loopback or a management network."},
    Option{"metrics.port", Kind::integer, &DaemonSettings::metrics_port, "7481", 0, 65535, "",
           "Port for the operational HTTP endpoint; 0 picks a free port."},
};

Result<std::uint64_t> parse_number(std::string_view digits) {
    std::uint64_t v = 0;
    const auto [ptr, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), v);
    if (digits.empty() || ec != std::errc() || ptr != digits.data() + digits.size()) {
        return make_error(ErrorCode::invalid_argument, "'{}' is not a non-negative integer",
                          digits);
    }
    return v;
}

// Splits "16MiB" into ("16", "MiB").
std::pair<std::string_view, std::string_view> split_unit(std::string_view text) {
    const auto unit = text.find_first_not_of("0123456789");
    if (unit == std::string_view::npos) {
        return {text, {}};
    }
    return {text.substr(0, unit), text.substr(unit)};
}

Result<std::uint64_t> scaled(std::string_view text,
                             std::span<const std::pair<std::string_view, std::uint64_t>> units,
                             std::string_view what) {
    const auto [digits, unit] = split_unit(text);
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t n, parse_number(digits));
    for (const auto& [name, factor] : units) {
        if (unit == name) {
            const auto v = checked_mul(n, factor);
            if (!v) {
                return make_error(ErrorCode::invalid_argument, "{} '{}' overflows", what, text);
            }
            return *v;
        }
    }
    return make_error(ErrorCode::invalid_argument, "{} '{}' has an unknown unit '{}'", what, text,
                      unit);
}

std::string format_duration(milliseconds d) {
    const auto ms = static_cast<std::uint64_t>(d.count());
    for (const auto& [unit, factor] : std::array<std::pair<std::string_view, std::uint64_t>, 4>{
             {{"d", static_cast<std::uint64_t>(kDay)},
              {"h", 3'600'000},
              {"m", 60'000},
              {"s", 1'000}}}) {
        if (ms != 0 && ms % factor == 0) {
            return std::format("{}{}", ms / factor, unit);
        }
    }
    return std::format("{}ms", ms);
}

std::string format_size(std::uint64_t b) {
    for (const auto& [unit, factor] : std::array<std::pair<std::string_view, std::uint64_t>, 3>{
             {{"GiB", GiB}, {"MiB", MiB}, {"KiB", KiB}}}) {
        if (b != 0 && b % factor == 0) {
            return std::format("{}{}", b / factor, unit);
        }
    }
    return std::format("{}", b);
}

Status apply(const Option& opt, std::string_view text, DaemonSettings& s) {
    switch (opt.kind) {
        case Kind::string:
            s.*std::get<std::string DaemonSettings::*>(opt.member) = std::string(text);
            return {};
        case Kind::choice: {
            std::string_view rest = opt.choices;
            while (!rest.empty()) {
                const auto bar = rest.find('|');
                if (rest.substr(0, bar) == text) {
                    s.*std::get<std::string DaemonSettings::*>(opt.member) = std::string(text);
                    return {};
                }
                rest = bar == std::string_view::npos ? std::string_view{} : rest.substr(bar + 1);
            }
            return make_error(ErrorCode::invalid_argument, "{} must be one of {}, got '{}'",
                              opt.key, opt.choices, text);
        }
        case Kind::boolean:
            if (text != "true" && text != "false") {
                return make_error(ErrorCode::invalid_argument, "{} must be true or false, got '{}'",
                                  opt.key, text);
            }
            s.*std::get<bool DaemonSettings::*>(opt.member) = text == "true";
            return {};
        case Kind::integer:
        case Kind::size: {
            Result<std::uint64_t> v =
                opt.kind == Kind::size ? parse_size(text) : parse_number(text);
            if (!v.ok()) {
                return with_context(v.error(), opt.key);
            }
            if (*v < opt.min || *v > opt.max) {
                return opt.kind == Kind::size
                           ? make_error(ErrorCode::invalid_argument,
                                        "{} must be in [{}, {}], got {}", opt.key,
                                        format_size(opt.min), format_size(opt.max), text)
                           : make_error(ErrorCode::invalid_argument,
                                        "{} must be in [{}, {}], got {}", opt.key, opt.min, opt.max,
                                        text);
            }
            s.*std::get<std::uint64_t DaemonSettings::*>(opt.member) = *v;
            return {};
        }
        case Kind::duration: {
            Result<milliseconds> v = parse_duration(text);
            if (!v.ok()) {
                return with_context(v.error(), opt.key);
            }
            const auto ms = static_cast<std::uint64_t>(v->count());
            if (ms < opt.min || ms > opt.max) {
                return make_error(ErrorCode::invalid_argument, "{} must be in [{}, {}], got {}",
                                  opt.key, format_duration(milliseconds(opt.min)),
                                  format_duration(milliseconds(opt.max)), text);
            }
            s.*std::get<milliseconds DaemonSettings::*>(opt.member) = *v;
            return {};
        }
    }
    return make_error(ErrorCode::internal, "unhandled option kind");
}

Status check_cross_field(const DaemonSettings& s) {
    if (s.data_dir.empty()) {
        return make_error(ErrorCode::invalid_argument, "storage.data_dir is required");
    }
    if (s.listen_address.empty()) {
        return make_error(ErrorCode::invalid_argument, "server.listen_address must not be empty");
    }
    if (s.min_session_timeout > s.max_session_timeout) {
        return make_error(ErrorCode::invalid_argument,
                          "groups.min_session_timeout exceeds groups.max_session_timeout");
    }
    if (s.require_authentication && (s.credentials_file.empty() || s.acl_file.empty())) {
        return make_error(ErrorCode::invalid_argument,
                          "security.require_authentication needs security.credentials_file and "
                          "security.acl_file");
    }
    if (!s.require_authentication && (!s.credentials_file.empty() || !s.acl_file.empty())) {
        return make_error(ErrorCode::invalid_argument,
                          "security.credentials_file and security.acl_file take effect only with "
                          "security.require_authentication = true");
    }
    if (s.tls_certificate_file.empty() != s.tls_private_key_file.empty()) {
        return make_error(ErrorCode::invalid_argument,
                          "security.tls_certificate_file and security.tls_private_key_file go "
                          "together");
    }
    if (s.default_max_batch_bytes + 1024 > s.max_payload_size) {
        return make_error(ErrorCode::invalid_argument,
                          "topic_defaults.max_batch_bytes must leave room for request framing "
                          "within server.max_payload_size");
    }
    return {};
}

}  // namespace

Result<std::uint64_t> parse_size(std::string_view text) {
    static constexpr std::array<std::pair<std::string_view, std::uint64_t>, 5> kUnits{
        {{"", 1}, {"B", 1}, {"KiB", KiB}, {"MiB", MiB}, {"GiB", GiB}}};
    return scaled(text, kUnits, "size");
}

Result<milliseconds> parse_duration(std::string_view text) {
    static constexpr std::array<std::pair<std::string_view, std::uint64_t>, 5> kUnits{
        {{"ms", 1}, {"s", 1000}, {"m", 60'000}, {"h", 3'600'000}, {"d", 86'400'000}}};
    if (text == "0") {
        return milliseconds(0);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t ms, scaled(text, kUnits, "duration"));
    if (ms > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        return make_error(ErrorCode::invalid_argument, "duration '{}' overflows", text);
    }
    return milliseconds(static_cast<std::int64_t>(ms));
}

Status check_schema() {
    DaemonSettings scratch;
    for (std::size_t i = 0; i < kOptions.size(); ++i) {
        const Option& opt = kOptions[i];
        for (std::size_t j = 0; j < i; ++j) {
            if (kOptions[j].key == opt.key) {
                return make_error(ErrorCode::internal, "option {} is declared twice", opt.key);
            }
        }
        if (opt.default_value.empty()) {
            continue;  // required option without a default
        }
        if (Status s = apply(opt, opt.default_value, scratch); !s.ok()) {
            return make_error(ErrorCode::internal, "default of {} is invalid: {}", opt.key,
                              s.error().message());
        }
    }
    return {};
}

DaemonSettings default_settings() {
    DaemonSettings s;
    for (const Option& opt : kOptions) {
        // Defaults are checked by the schema test; an invalid one is a
        // programming error caught before release.
        (void)apply(opt, opt.default_value, s);
    }
    return s;
}

Result<DaemonSettings> load_settings(const std::vector<ConfigEntry>& entries) {
    DaemonSettings s = default_settings();
    for (const ConfigEntry& e : entries) {
        const auto it = std::find_if(kOptions.begin(), kOptions.end(),
                                     [&](const Option& o) { return o.key == e.key; });
        if (it == kOptions.end()) {
            return make_error(ErrorCode::invalid_argument, "line {}: unknown option {}", e.line,
                              e.key);
        }
        if (Status applied = apply(*it, e.value, s); !applied.ok()) {
            return with_context(applied.error(), std::format("line {}", e.line));
        }
    }
    RIVET_TRY(check_cross_field(s));
    return s;
}

Result<DaemonSettings> load_settings_text(std::string_view text) {
    RIVET_ASSIGN_OR_RETURN(const std::vector<ConfigEntry> entries, parse_config(text));
    return load_settings(entries);
}

std::string configuration_reference() {
    std::string out =
        "# rivetd configuration reference\n\n"
        "Generated from the option schema in `src/config/settings.cpp` by\n"
        "`rivetd --print-config-reference`; `tests/unit/config` fails if this file\n"
        "is out of date.\n\n"
        "Syntax: `[section]` headers and `key = value` lines; `#` starts a comment.\n"
        "Sizes take `B`, `KiB`, `MiB`, `GiB`; durations take `ms`, `s`, `m`, `h`,\n"
        "`d`. Unknown keys are rejected.\n";
    std::string_view section;
    for (const Option& opt : kOptions) {
        const std::string_view sec = opt.key.substr(0, opt.key.find('.'));
        const std::string_view name = opt.key.substr(opt.key.find('.') + 1);
        if (sec != section) {
            section = sec;
            out += std::format(
                "\n## [{}]\n\n| Option | Type | Default | Range | Description |\n"
                "| --- | --- | --- | --- | --- |\n",
                sec);
        }
        std::string type;
        std::string range;
        switch (opt.kind) {
            case Kind::string:
                type = "string";
                break;
            case Kind::boolean:
                type = "bool";
                break;
            case Kind::choice:
                type = "enum";
                range = std::string(opt.choices);
                break;
            case Kind::integer:
                type = "integer";
                range = std::format("{} – {}", opt.min, opt.max);
                break;
            case Kind::size:
                type = "size";
                range = std::format("{} – {}", format_size(opt.min), format_size(opt.max));
                break;
            case Kind::duration:
                type = "duration";
                range = std::format("{} – {}", format_duration(milliseconds(opt.min)),
                                    format_duration(milliseconds(opt.max)));
                break;
        }
        for (char& c : range) {
            if (c == '|') {
                c = '/';
            }
        }
        const std::string dflt = !opt.default_value.empty() ? std::format("`{}`", opt.default_value)
                                 : opt.optional             ? std::string("(none)")
                                                            : std::string("(required)");
        out +=
            std::format("| `{}` | {} | {} | {} | {} |\n", name, type, dflt, range, opt.description);
    }
    return out;
}

}  // namespace rivet::config
