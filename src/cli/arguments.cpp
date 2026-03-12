#include "cli/arguments.hpp"

#include <algorithm>
#include <charconv>
#include <limits>

#include "base/try.hpp"
#include "config/settings.hpp"
#include "security/credentials.hpp"

namespace rivet::cli {
namespace {

constexpr std::uint16_t kDefaultPort = 7480;

Error invalid(std::string message) {
    return Error(ErrorCode::invalid_argument, std::move(message));
}

const OptionSpec* find_option(std::span<const OptionSpec> options, std::string_view name) {
    const auto it =
        std::ranges::find_if(options, [name](const OptionSpec& o) { return o.name == name; });
    return it == options.end() ? nullptr : &*it;
}

std::optional<std::uint64_t> digits(std::string_view text) {
    std::uint64_t v = 0;
    const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), v);
    if (text.empty() || ec != std::errc() || end != text.data() + text.size()) {
        return std::nullopt;
    }
    return v;
}

}  // namespace

std::optional<std::string> Arguments::value(std::string_view option) const {
    const auto it = values.find(option);
    return it == values.end() ? std::nullopt : std::optional<std::string>(it->second);
}

std::vector<std::string> Arguments::all(std::string_view option) const {
    const auto it = repeated.find(option);
    return it == repeated.end() ? std::vector<std::string>{} : it->second;
}

Result<Arguments> parse_arguments(std::span<const std::string> args,
                                  std::span<const OptionSpec> options) {
    Arguments out;
    bool only_positionals = false;
    for (std::size_t i = 0; i < args.size(); ++i) {
        std::string_view arg = args[i];
        if (only_positionals || arg == "-" || !arg.starts_with("-")) {
            out.positionals.emplace_back(arg);
            continue;
        }
        if (arg == "--") {
            only_positionals = true;
            continue;
        }
        if (arg == "-h") {
            arg = "--help";
        }
        std::optional<std::string_view> inline_value;
        if (const auto eq = arg.find('='); eq != std::string_view::npos) {
            inline_value = arg.substr(eq + 1);
            arg = arg.substr(0, eq);
        }
        const OptionSpec* spec = find_option(options, arg);
        if (spec == nullptr) {
            // The option's value is not repeated: it could be a credential.
            return invalid("unknown option " + std::string(arg));
        }
        if (spec->kind == OptionSpec::Kind::flag) {
            if (inline_value) {
                return invalid(std::string(arg) + " takes no value");
            }
            out.flags.emplace(arg);
            continue;
        }
        std::string value;
        if (inline_value) {
            value = std::string(*inline_value);
        } else if (i + 1 < args.size()) {
            value = args[++i];
        } else {
            return invalid(std::string(arg) + " needs a value");
        }
        if (spec->kind == OptionSpec::Kind::repeated) {
            out.repeated[std::string(arg)].push_back(std::move(value));
        } else if (!out.values.emplace(std::string(arg), std::move(value)).second) {
            return invalid(std::string(arg) + " given twice");
        }
    }
    return out;
}

Result<ServerAddress> parse_server(std::string_view text) {
    if (text.empty()) {
        return invalid("the server address is empty");
    }
    ServerAddress address;
    std::string_view port_text;
    if (text.front() == '[') {
        const auto close = text.find(']');
        if (close == std::string_view::npos || close == 1) {
            return invalid("'" + std::string(text) + "' is not HOST:PORT");
        }
        address.host = std::string(text.substr(1, close - 1));
        const std::string_view rest = text.substr(close + 1);
        if (!rest.empty()) {
            if (rest.front() != ':') {
                return invalid("'" + std::string(text) + "' is not [HOST]:PORT");
            }
            port_text = rest.substr(1);
        }
    } else if (const auto colon = text.rfind(':'); colon != std::string_view::npos) {
        if (text.find(':') != colon) {
            return invalid("write an IPv6 address in brackets: [" + std::string(text) + "]:PORT");
        }
        address.host = std::string(text.substr(0, colon));
        port_text = text.substr(colon + 1);
    } else {
        address.host = std::string(text);
    }
    if (address.host.empty()) {
        return invalid("'" + std::string(text) + "' has no host");
    }
    address.port = kDefaultPort;
    if (!port_text.empty() || text.ends_with(':')) {
        const std::optional<std::uint64_t> port = digits(port_text);
        if (!port || *port == 0 || *port > std::numeric_limits<std::uint16_t>::max()) {
            return invalid("'" + std::string(port_text) + "' is not a port (1 to 65535)");
        }
        address.port = static_cast<std::uint16_t>(*port);
    }
    return address;
}

Result<std::chrono::milliseconds> parse_positive_duration(std::string_view what,
                                                          std::string_view text) {
    Result<std::chrono::milliseconds> d = config::parse_duration(text);
    if (!d.ok()) {
        return invalid(std::string(what) + ": " + d.error().message()
                       + " (use for example 500ms, 5s, 2m, 1h, 7d)");
    }
    if (d->count() <= 0) {
        return invalid(std::string(what) + " must be positive");
    }
    return d;
}

Result<std::uint64_t> parse_count(std::string_view what, std::string_view text, std::uint64_t max) {
    const std::optional<std::uint64_t> v = digits(text);
    if (!v || *v > max) {
        return invalid(std::string(what) + " must be an integer from 0 to " + std::to_string(max)
                       + ", not '" + std::string(text) + "'");
    }
    return *v;
}

Result<std::int64_t> parse_retention(std::string_view text) {
    if (text == "unlimited") {
        return std::int64_t{-1};
    }
    RIVET_ASSIGN_OR_RETURN(const std::chrono::milliseconds d,
                           parse_positive_duration("--retention", text));
    return d.count();
}

Result<std::uint64_t> parse_size_value(std::string_view what, std::string_view text) {
    Result<std::uint64_t> size = config::parse_size(text);
    if (!size.ok()) {
        return invalid(std::string(what) + ": " + size.error().message()
                       + " (use for example 1048576, 64KiB, 1MiB, 1GiB)");
    }
    return size;
}

Result<std::int64_t> parse_retention_bytes(std::string_view text) {
    if (text == "unlimited") {
        return std::int64_t{-1};
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t bytes, parse_size_value("--retention-bytes", text));
    if (bytes == 0
        || bytes > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        return invalid("--retention-bytes must be positive, or 'unlimited'");
    }
    return static_cast<std::int64_t>(bytes);
}

Result<StartSpec> parse_start(std::string_view what, std::string_view text) {
    if (text == "earliest") {
        return StartSpec{.kind = StartSpec::Kind::earliest};
    }
    if (text == "latest") {
        return StartSpec{.kind = StartSpec::Kind::latest};
    }
    std::string_view offset_text = text;
    if (text.starts_with("offset:")) {
        offset_text = text.substr(7);
    }
    if (const std::optional<std::uint64_t> offset = digits(offset_text)) {
        return StartSpec{.kind = StartSpec::Kind::offset, .offset = *offset};
    }
    if (text.starts_with("time:")) {
        const std::string_view when = text.substr(5);
        if (const std::optional<std::uint64_t> ms = digits(when)) {
            if (*ms > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
                return invalid(std::string(what) + ": time " + std::string(when) + " overflows");
            }
            return StartSpec{.kind = StartSpec::Kind::time,
                             .time_ms = static_cast<std::int64_t>(*ms)};
        }
        Result<std::int64_t> parsed = security::parse_utc_timestamp(when);
        if (!parsed.ok()) {
            return invalid(std::string(what) + ": '" + std::string(when)
                           + "' is neither milliseconds since the epoch nor YYYY-MM-DDTHH:MM:SSZ");
        }
        return StartSpec{.kind = StartSpec::Kind::time, .time_ms = *parsed};
    }
    return invalid(std::string(what) + " must be earliest, latest, offset:N or time:T, not '"
                   + std::string(text) + "'");
}

Result<std::pair<std::string, std::string>> parse_header(std::string_view text) {
    const auto eq = text.find('=');
    if (eq == std::string_view::npos || eq == 0) {
        return invalid("--header must be NAME=VALUE, not '" + std::string(text) + "'");
    }
    return std::pair<std::string, std::string>(std::string(text.substr(0, eq)),
                                               std::string(text.substr(eq + 1)));
}

}  // namespace rivet::cli
