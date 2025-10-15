#include "observability/log.hpp"

#include <chrono>
#include <cstdio>
#include <format>

#include "base/clock.hpp"

namespace rivet::obs {
namespace {

bool needs_quotes(std::string_view v) {
    if (v.empty()) {
        return true;
    }
    for (const char c : v) {
        if (c <= ' ' || c == '"' || c == '=' || c == '\\' || c == 0x7F) {
            return true;
        }
    }
    return false;
}

void append_value(std::string& out, std::string_view v) {
    if (!needs_quotes(v)) {
        out += v;
        return;
    }
    out += '"';
    for (const char c : v) {
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (static_cast<unsigned char>(c) < 0x20 || c == 0x7F) {
                    out += std::format("\\x{:02x}", static_cast<unsigned char>(c));
                } else {
                    out += c;
                }
        }
    }
    out += '"';
}

}  // namespace

std::string_view to_string(LogLevel level) noexcept {
    switch (level) {
        case LogLevel::debug:
            return "debug";
        case LogLevel::info:
            return "info";
        case LogLevel::warn:
            return "warn";
        case LogLevel::error:
            return "error";
    }
    return "unknown";
}

bool parse_log_level(std::string_view s, LogLevel& out) noexcept {
    for (const LogLevel l : {LogLevel::debug, LogLevel::info, LogLevel::warn, LogLevel::error}) {
        if (s == to_string(l)) {
            out = l;
            return true;
        }
    }
    return false;
}

Logger::Logger()
    : sink_([](std::string_view line) {
          // A failed diagnostic write has nowhere better to be reported.
          (void)std::fwrite(line.data(), 1, line.size(), stderr);
          (void)std::fputc('\n', stderr);
      }) {}

void Logger::set_sink(Sink sink) {
    const std::scoped_lock lock(mu_);
    sink_ = std::move(sink);
}

std::string Logger::format(std::int64_t wall_time_ms, LogLevel level, std::string_view event,
                           std::initializer_list<Field> fields) {
    const auto tp =
        std::chrono::sys_time<std::chrono::milliseconds>(std::chrono::milliseconds(wall_time_ms));
    std::string out = std::format("ts={:%Y-%m-%dT%H:%M:%S}Z level={} event=", tp, to_string(level));
    append_value(out, event);
    for (const Field& f : fields) {
        out += ' ';
        out += f.key();
        out += '=';
        append_value(out, f.value());
    }
    return out;
}

void Logger::log(LogLevel level, std::string_view event, std::initializer_list<Field> fields) {
    if (!enabled(level)) {
        return;
    }
    const std::string line = format(system_clock().wall_time_ms(), level, event, fields);
    const std::scoped_lock lock(mu_);
    sink_(line);
}

Logger& logger() noexcept {
    static Logger instance;
    return instance;
}

}  // namespace rivet::obs
