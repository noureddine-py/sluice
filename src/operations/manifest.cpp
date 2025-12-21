#include "operations/manifest.hpp"

#include <algorithm>
#include <charconv>
#include <format>
#include <set>

#include "base/try.hpp"
#include "catalog/topic.hpp"
#include "operations/log_reader.hpp"
#include "operations/sha256.hpp"
#include "storage/segment.hpp"

namespace rivet::operations {
namespace {

std::vector<std::string_view> split(std::string_view text, char separator = ' ') {
    std::vector<std::string_view> out;
    std::size_t start = 0;
    while (start <= text.size()) {
        const std::size_t at = text.find(separator, start);
        const std::size_t end = at == std::string_view::npos ? text.size() : at;
        out.push_back(text.substr(start, end - start));
        start = end + 1;
    }
    return out;
}

template <typename T>
std::optional<T> parse_number(std::string_view s) {
    T v{};
    const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    if (ec != std::errc() || end != s.data() + s.size() || s.empty()
        || (s.size() > 1 && s.front() == '0') || s.front() == '+') {
        return std::nullopt;
    }
    return v;
}

bool is_decimal_id(std::string_view s) {
    return parse_number<std::uint64_t>(s).has_value();
}

bool is_hex_digest(std::string_view s) {
    return s.size() == 64 && std::all_of(s.begin(), s.end(), [](char c) {
               return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
           });
}

}  // namespace

bool is_backup_path(std::string_view path) {
    if (path == "FORMAT" || path == "meta/snapshot") {
        return true;
    }
    const auto components = split(path, '/');
    const auto segment = [](std::string_view name) {
        return storage::parse_segment_file_name(name).has_value()
               || parse_index_file_name(name).has_value();
    };
    if (components.size() == 3) {
        return components[0] == "meta" && components[1] == "log" && segment(components[2]);
    }
    if (components.size() == 4) {
        return components[0] == "topics" && is_decimal_id(components[1])
               && is_decimal_id(components[2]) && segment(components[3]);
    }
    return false;
}

Result<std::string> encode_manifest(const Manifest& m) {
    std::string out = std::format("rivet-backup {}\n", kManifestVersion);
    out += std::format("created_ms {}\n", m.created_ms);
    out += std::format("data_format {}\n", m.data_format);
    out += std::format("incarnation {}\n", m.incarnation);
    out += std::format("metadata_log {} {}\n", m.metadata_log_start, m.metadata_log_end);
    out += m.snapshot_applied_offset ? std::format("snapshot {}\n", *m.snapshot_applied_offset)
                                     : std::string("snapshot none\n");
    for (const ManifestTopic& t : m.topics) {
        out += std::format("topic {} {} {} {}\n", t.id, t.partitions,
                           catalog::to_string(t.durability), t.name);
    }
    for (const ManifestPartition& p : m.partitions) {
        out += std::format("partition {} {} {} {}\n", p.topic_id, p.partition, p.log_start_offset,
                           p.log_end_offset);
    }
    for (const ManifestFile& f : m.files) {
        out += std::format("file {} {} {}\n", f.size, f.sha256, f.path);
    }
    RIVET_ASSIGN_OR_RETURN(const std::string digest, sha256_hex(as_bytes(out)));
    out += std::format("end {}\n", digest);
    return out;
}

Result<Manifest> decode_manifest(std::string_view text) {
    const auto bad = [](std::size_t line, std::string_view why) {
        return make_error(ErrorCode::corrupt_data, "manifest line {}: {}", line, why);
    };
    // The digest line comes last; everything before it is what it covers.
    if (!text.ends_with('\n')) {
        return make_error(ErrorCode::corrupt_data,
                          "manifest is truncated (no final newline): the backup is incomplete");
    }
    const std::size_t end_at = text.rfind("\nend ");
    if (end_at == std::string_view::npos) {
        return make_error(ErrorCode::corrupt_data,
                          "manifest has no end line: it is truncated or not a manifest");
    }
    const std::string_view covered = text.substr(0, end_at + 1);
    const std::string_view end_line = text.substr(end_at + 1, text.size() - end_at - 2);
    const std::string_view stated = end_line.substr(4);
    if (!is_hex_digest(stated)) {
        return make_error(ErrorCode::corrupt_data, "manifest end line is malformed");
    }
    RIVET_ASSIGN_OR_RETURN(const std::string actual, sha256_hex(as_bytes(covered)));
    if (actual != stated) {
        return make_error(ErrorCode::corrupt_data,
                          "manifest digest mismatch: the manifest was modified or damaged");
    }

    Manifest m;
    std::set<std::string_view> seen_keys;
    std::set<std::string, std::less<>> paths;
    std::set<std::pair<std::uint64_t, std::uint32_t>> partitions;
    std::size_t number = 0;
    std::size_t start = 0;
    while (start < covered.size()) {
        const std::size_t nl = covered.find('\n', start);
        const std::string_view line = covered.substr(start, nl - start);
        start = nl + 1;
        ++number;
        const auto f = split(line);
        const std::string_view key = f[0];
        if (number == 1) {
            if (key != "rivet-backup" || f.size() != 2) {
                return bad(number, "not a Rivet backup manifest");
            }
            if (f[1] != std::to_string(kManifestVersion)) {
                return make_error(ErrorCode::unsupported_format,
                                  "manifest version {} is not supported (this build reads {})",
                                  f[1], kManifestVersion);
            }
            continue;
        }
        const bool single = key == "created_ms" || key == "data_format" || key == "incarnation"
                            || key == "metadata_log" || key == "snapshot";
        if (single && !seen_keys.insert(key).second) {
            return bad(number, std::format("'{}' appears twice", key));
        }
        if (key == "created_ms" && f.size() == 2 && parse_number<std::int64_t>(f[1])) {
            m.created_ms = *parse_number<std::int64_t>(f[1]);
        } else if (key == "data_format" && f.size() >= 2) {
            m.data_format = std::string(line.substr(key.size() + 1));
        } else if (key == "incarnation" && f.size() == 2 && parse_number<std::uint64_t>(f[1])) {
            m.incarnation = *parse_number<std::uint64_t>(f[1]);
        } else if (key == "metadata_log" && f.size() == 3 && parse_number<std::uint64_t>(f[1])
                   && parse_number<std::uint64_t>(f[2])) {
            m.metadata_log_start = *parse_number<std::uint64_t>(f[1]);
            m.metadata_log_end = *parse_number<std::uint64_t>(f[2]);
        } else if (key == "snapshot" && f.size() == 2
                   && (f[1] == "none" || parse_number<std::uint64_t>(f[1]))) {
            if (f[1] != "none") {
                m.snapshot_applied_offset = parse_number<std::uint64_t>(f[1]);
            }
        } else if (key == "topic" && f.size() == 5) {
            const auto id = parse_number<std::uint64_t>(f[1]);
            const auto count = parse_number<std::uint32_t>(f[2]);
            const auto durability = catalog::parse_durability(f[3]);
            if (!id || !count || !durability || !catalog::validate_topic_name(f[4]).ok()) {
                return bad(number, "malformed topic");
            }
            m.topics.push_back({*id, std::string(f[4]), *count, *durability});
        } else if (key == "partition" && f.size() == 5) {
            const auto id = parse_number<std::uint64_t>(f[1]);
            const auto index = parse_number<std::uint32_t>(f[2]);
            const auto first = parse_number<std::uint64_t>(f[3]);
            const auto last = parse_number<std::uint64_t>(f[4]);
            if (!id || !index || !first || !last || *last < *first
                || !partitions.insert({*id, *index}).second) {
                return bad(number, "malformed or duplicate partition");
            }
            m.partitions.push_back({*id, *index, *first, *last});
        } else if (key == "file" && f.size() == 4) {
            const auto size = parse_number<std::uint64_t>(f[1]);
            if (!size || !is_hex_digest(f[2]) || !is_backup_path(f[3])) {
                return bad(number, std::format("malformed file entry or path '{}'", f[3]));
            }
            if (!paths.insert(std::string(f[3])).second) {
                return bad(number, std::format("file '{}' is listed twice", f[3]));
            }
            m.files.push_back({*size, std::string(f[2]), std::string(f[3])});
        } else {
            return bad(number, std::format("unexpected '{}'", key));
        }
    }
    for (const std::string_view required :
         {"created_ms", "data_format", "incarnation", "metadata_log", "snapshot"}) {
        if (!seen_keys.contains(required)) {
            return make_error(ErrorCode::corrupt_data, "manifest has no '{}' line", required);
        }
    }
    // Every partition file must belong to a listed partition of a listed topic.
    std::set<std::pair<std::uint64_t, std::uint32_t>> declared;
    for (const ManifestTopic& t : m.topics) {
        for (std::uint32_t p = 0; p < t.partitions; ++p) {
            declared.insert({t.id, p});
        }
    }
    if (declared != partitions) {
        return make_error(ErrorCode::corrupt_data,
                          "manifest partitions do not match its topics' partition counts");
    }
    for (const ManifestFile& file : m.files) {
        if (!file.path.starts_with("topics/")) {
            continue;
        }
        const auto components = split(file.path, '/');  // topics/<id>/<index>/<segment>
        const auto id = parse_number<std::uint64_t>(components[1]);
        const auto index = parse_number<std::uint32_t>(components[2]);
        if (!id || !index || !declared.contains({*id, *index})) {
            return make_error(ErrorCode::corrupt_data, "file '{}' belongs to no listed partition",
                              file.path);
        }
    }
    return m;
}

}  // namespace rivet::operations
