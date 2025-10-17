#include "config/config_file.hpp"

#include <algorithm>
#include <set>

#include "base/try.hpp"

namespace rivet::config {
namespace {

bool is_name_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
}

bool valid_name(std::string_view s) {
    return !s.empty() && std::all_of(s.begin(), s.end(), is_name_char);
}

std::string_view trim(std::string_view s) {
    const auto first = s.find_first_not_of(" \t");
    if (first == std::string_view::npos) {
        return {};
    }
    const auto last = s.find_last_not_of(" \t");
    return s.substr(first, last - first + 1);
}

Error line_error(std::size_t line, std::string_view what) {
    return make_error(ErrorCode::invalid_argument, "line {}: {}", line, what);
}

// Parses the right-hand side: either a "quoted string" (backslash escapes
// only for a quote or a backslash) or a bare token ending at '#' or end of
// line.
Result<std::string> parse_value(std::string_view raw, std::size_t line) {
    raw = trim(raw);
    if (raw.empty()) {
        return line_error(line, "missing value");
    }
    if (raw.front() != '"') {
        const auto hash = raw.find('#');
        const std::string_view value = trim(raw.substr(0, hash));
        if (value.empty()) {
            return line_error(line, "missing value");
        }
        if (value.find('"') != std::string_view::npos) {
            return line_error(line, "unexpected '\"' in unquoted value");
        }
        return std::string(value);
    }
    std::string out;
    std::size_t i = 1;
    for (; i < raw.size(); ++i) {
        const char c = raw[i];
        if (c == '\\') {
            if (i + 1 >= raw.size() || (raw[i + 1] != '"' && raw[i + 1] != '\\')) {
                return line_error(line, "invalid escape in quoted value");
            }
            out += raw[++i];
        } else if (c == '"') {
            break;
        } else {
            out += c;
        }
    }
    if (i >= raw.size()) {
        return line_error(line, "unterminated quoted value");
    }
    const std::string_view rest = trim(raw.substr(i + 1));
    if (!rest.empty() && rest.front() != '#') {
        return line_error(line, "unexpected text after quoted value");
    }
    return out;
}

}  // namespace

Result<std::vector<ConfigEntry>> parse_config(std::string_view text) {
    if (text.size() > kMaxConfigBytes) {
        return make_error(ErrorCode::invalid_argument, "configuration is {} bytes, limit {}",
                          text.size(), kMaxConfigBytes);
    }
    std::vector<ConfigEntry> entries;
    std::set<std::string, std::less<>> seen;
    std::string section;
    std::size_t line_no = 0;
    std::size_t pos = 0;
    while (pos <= text.size()) {
        const auto end = text.find('\n', pos);
        std::string_view line =
            text.substr(pos, end == std::string_view::npos ? std::string_view::npos : end - pos);
        pos = end == std::string_view::npos ? text.size() + 1 : end + 1;
        ++line_no;
        if (line.size() > kMaxLineBytes) {
            return line_error(line_no, "line too long");
        }
        if (!line.empty() && line.back() == '\r') {
            line.remove_suffix(1);
        }
        if (line.find('\0') != std::string_view::npos) {
            return line_error(line_no, "NUL byte");
        }
        const std::string_view t = trim(line);
        if (t.empty() || t.front() == '#') {
            continue;
        }
        if (t.front() == '[') {
            const auto close = t.find(']');
            if (close == std::string_view::npos) {
                return line_error(line_no, "unterminated section header");
            }
            const std::string_view rest = trim(t.substr(close + 1));
            if (!rest.empty() && rest.front() != '#') {
                return line_error(line_no, "unexpected text after section header");
            }
            const std::string_view name = trim(t.substr(1, close - 1));
            if (!valid_name(name)) {
                return line_error(line_no, "section names use [a-z0-9_]");
            }
            section = std::string(name);
            continue;
        }
        const auto eq = t.find('=');
        if (eq == std::string_view::npos) {
            return line_error(line_no, "expected 'key = value'");
        }
        const std::string_view key = trim(t.substr(0, eq));
        if (!valid_name(key)) {
            return line_error(line_no, "keys use [a-z0-9_]");
        }
        if (section.empty()) {
            return line_error(line_no, "key outside of any [section]");
        }
        RIVET_ASSIGN_OR_RETURN(std::string value, parse_value(t.substr(eq + 1), line_no));
        std::string full = section + "." + std::string(key);
        if (!seen.insert(full).second) {
            return line_error(line_no, "duplicate key " + full);
        }
        entries.push_back(ConfigEntry{std::move(full), std::move(value), line_no});
    }
    return entries;
}

}  // namespace rivet::config
