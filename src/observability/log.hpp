#pragma once

// Structured logging in logfmt: one line per event,
//   ts=2026-11-15T12:00:00.123Z level=warn event=partition_truncated topic=orders partition=3
// Events are snake_case identifiers; fields carry the variable parts so logs
// stay greppable and machine-parseable.
//
// Values are written as is when they are printable ASCII without spaces,
// quotes, '=' or backslashes; otherwise quoted, with \", \\, \n, \r, \t and
// \xNN for every other byte outside 0x20..0x7E. A line is therefore always
// printable ASCII, and client-supplied text cannot end it or appear to.
//
// Rules: never log credentials or record payloads (use Redacted for any value
// derived from a secret); do not log per-message events on hot paths.
//
// Thread-safe. Lines are written whole under a mutex; the default sink is
// stderr.

#include <atomic>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>

namespace rivet::obs {

enum class LogLevel : std::uint8_t { debug = 0, info = 1, warn = 2, error = 3 };

[[nodiscard]] std::string_view to_string(LogLevel level) noexcept;
[[nodiscard]] bool parse_log_level(std::string_view s, LogLevel& out) noexcept;

// A value that must never appear in a log line. It prints as "***".
struct Redacted {};

class Field {
  public:
    Field(std::string_view key, std::string_view value) : key_(key), value_(value) {}
    Field(std::string_view key, const std::string& value) : key_(key), value_(value) {}
    Field(std::string_view key, const char* value) : key_(key), value_(value) {}
    Field(std::string_view key, bool value) : key_(key), value_(value ? "true" : "false") {}
    Field(std::string_view key, Redacted /*value*/) : key_(key), value_("***") {}
    template <typename T,
              typename = std::enable_if_t<std::is_integral_v<T> && !std::is_same_v<T, bool>>>
    Field(std::string_view key, T value) : key_(key), value_(std::to_string(value)) {}

    [[nodiscard]] std::string_view key() const noexcept { return key_; }
    [[nodiscard]] const std::string& value() const noexcept { return value_; }

  private:
    std::string_view key_;
    std::string value_;
};

class Logger {
  public:
    using Sink = std::function<void(std::string_view line)>;

    Logger();
    Logger(const Logger&) = delete;
    Logger& operator=(const Logger&) = delete;

    void set_level(LogLevel level) noexcept { level_.store(level); }
    [[nodiscard]] bool enabled(LogLevel level) const noexcept { return level >= level_.load(); }
    // Replaces the sink (tests capture lines this way). The sink is called
    // with the mutex held and must not log.
    void set_sink(Sink sink);

    void log(LogLevel level, std::string_view event, std::initializer_list<Field> fields);

    // Formats a line without writing it; exposed for tests.
    [[nodiscard]] static std::string format(std::int64_t wall_time_ms, LogLevel level,
                                            std::string_view event,
                                            std::initializer_list<Field> fields);

  private:
    std::atomic<LogLevel> level_{LogLevel::info};
    std::mutex mu_;
    Sink sink_;
};

// The process-wide logger.
[[nodiscard]] Logger& logger() noexcept;

inline void log_debug(std::string_view event, std::initializer_list<Field> fields = {}) {
    if (logger().enabled(LogLevel::debug)) {
        logger().log(LogLevel::debug, event, fields);
    }
}
inline void log_info(std::string_view event, std::initializer_list<Field> fields = {}) {
    logger().log(LogLevel::info, event, fields);
}
inline void log_warn(std::string_view event, std::initializer_list<Field> fields = {}) {
    logger().log(LogLevel::warn, event, fields);
}
inline void log_error(std::string_view event, std::initializer_list<Field> fields = {}) {
    logger().log(LogLevel::error, event, fields);
}

}  // namespace rivet::obs
