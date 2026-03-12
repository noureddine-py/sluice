#include "cli/output.hpp"

#include <algorithm>
#include <array>
#include <format>
#include <ostream>
#include <utility>

#include "base/bytes.hpp"
#include "operations/json_writer.hpp"

namespace rivet::cli {
namespace {

using operations::JsonWriter;

void emit(std::ostream& out, const std::string& document) {
    out << document << '\n';
}

// Columns padded to their widest cell; the last column is not padded.
void write_table(std::ostream& out, const std::vector<std::vector<std::string>>& rows) {
    std::vector<std::size_t> widths;
    for (const auto& row : rows) {
        widths.resize(std::max(widths.size(), row.size()), 0);
        for (std::size_t i = 0; i < row.size(); ++i) {
            widths[i] = std::max(widths[i], row[i].size());
        }
    }
    for (const auto& row : rows) {
        std::string line;
        for (std::size_t i = 0; i < row.size(); ++i) {
            line += row[i];
            if (i + 1 < row.size()) {
                line.append(widths[i] - row[i].size() + 2, ' ');
            }
        }
        out << line << '\n';
    }
}

std::string optional_number(const std::optional<std::uint64_t>& v) {
    return v ? std::to_string(*v) : std::string("-");
}

void json_optional(JsonWriter& w, const std::optional<std::uint64_t>& v) {
    if (v) {
        w.number(*v);
    } else {
        w.null();
    }
}

void json_config(JsonWriter& w, const TopicConfig& c) {
    w.begin_object();
    w.key("durability").string(to_string(c.durability));
    w.key("retention_ms").number(c.retention_ms);
    w.key("retention_bytes").number(c.retention_bytes);
    w.key("segment_bytes").number(c.segment_bytes);
    w.key("segment_ms").number(c.segment_ms);
    w.key("max_batch_bytes").number(static_cast<std::uint64_t>(c.max_batch_bytes));
    w.end_object();
}

}  // namespace

std::string format_duration_ms(std::int64_t ms) {
    if (ms < 0) {
        return "unlimited";
    }
    constexpr std::array<std::pair<std::string_view, std::int64_t>, 4> kUnits{
        {{"d", 86'400'000}, {"h", 3'600'000}, {"m", 60'000}, {"s", 1'000}}};
    for (const auto& [unit, factor] : kUnits) {
        if (ms != 0 && ms % factor == 0) {
            return std::format("{}{}", ms / factor, unit);
        }
    }
    return std::format("{}ms", ms);
}

std::string format_size(std::int64_t bytes) {
    if (bytes < 0) {
        return "unlimited";
    }
    constexpr std::array<std::pair<std::string_view, std::int64_t>, 3> kUnits{
        {{"GiB", 1LL << 30}, {"MiB", 1LL << 20}, {"KiB", 1LL << 10}}};
    for (const auto& [unit, factor] : kUnits) {
        if (bytes != 0 && bytes % factor == 0) {
            return std::format("{}{}", bytes / factor, unit);
        }
    }
    return std::to_string(bytes);
}

std::string escape_text(std::string_view bytes) {
    std::string out;
    out.reserve(bytes.size());
    for (const char c : bytes) {
        const auto b = static_cast<unsigned char>(c);
        if (c == '\\') {
            out += "\\\\";
        } else if (b >= 0x20 && b < 0x7f) {
            out += c;
        } else {
            out += std::format("\\x{:02x}", b);
        }
    }
    return out;
}

void write_status(std::ostream& out, const ServerStatus& status, std::string_view server,
                  bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("server").string(server);
        w.key("server_version").string(status.server_version);
        w.key("incarnation").number(status.incarnation);
        w.key("uptime_ms").number(static_cast<std::uint64_t>(status.uptime.count()));
        w.key("ready").boolean(status.ready);
        w.key("not_ready_reasons").begin_array();
        for (const std::string& reason : status.not_ready_reasons) {
            w.string(reason);
        }
        w.end_array();
        w.end_object();
        emit(out, doc);
        return;
    }
    std::vector<std::vector<std::string>> rows{
        {"server", std::string(server)},
        {"version", status.server_version},
        {"ready", status.ready ? "yes" : "no"},
        {"incarnation", std::to_string(status.incarnation)},
        {"uptime", format_duration_ms(status.uptime.count() - status.uptime.count() % 1000)},
    };
    for (const std::string& reason : status.not_ready_reasons) {
        rows.push_back({"not ready", escape_text(reason)});
    }
    write_table(out, rows);
}

void write_topic(std::ostream& out, const TopicInfo& topic, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("name").string(topic.name);
        w.key("topic_id").number(topic.topic_id);
        w.key("config");
        json_config(w, topic.config);
        w.key("partitions").begin_array();
        for (const PartitionInfo& p : topic.partitions) {
            w.begin_object();
            w.key("partition").number(static_cast<std::uint64_t>(p.index));
            w.key("log_start_offset").number(p.log_start_offset);
            w.key("high_watermark").number(p.high_watermark);
            w.key("state").string(to_string(p.state));
            w.key("size_bytes").number(p.size_bytes);
            w.end_object();
        }
        w.end_array();
        w.end_object();
        emit(out, doc);
        return;
    }
    const TopicConfig& c = topic.config;
    write_table(out, {
                         {"topic", escape_text(topic.name)},
                         {"topic id", std::to_string(topic.topic_id)},
                         {"durability", std::string(to_string(c.durability))},
                         {"retention", format_duration_ms(c.retention_ms)},
                         {"retention bytes", format_size(c.retention_bytes)},
                         {"segment bytes", format_size(static_cast<std::int64_t>(c.segment_bytes))},
                         {"segment age", format_duration_ms(c.segment_ms)},
                         {"max batch bytes", format_size(c.max_batch_bytes)},
                         {"partitions", std::to_string(topic.partitions.size())},
                     });
    out << '\n';
    std::vector<std::vector<std::string>> rows{
        {"PARTITION", "LOG START", "HIGH WATERMARK", "STATE", "SIZE"}};
    for (const PartitionInfo& p : topic.partitions) {
        rows.push_back({std::to_string(p.index), std::to_string(p.log_start_offset),
                        std::to_string(p.high_watermark), std::string(to_string(p.state)),
                        std::to_string(p.size_bytes)});
    }
    write_table(out, rows);
}

void write_topic_list(std::ostream& out, const std::vector<TopicSummary>& topics, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("topics").begin_array();
        for (const TopicSummary& t : topics) {
            w.begin_object();
            w.key("name").string(t.name);
            w.key("topic_id").number(t.topic_id);
            w.key("partitions").number(static_cast<std::uint64_t>(t.partitions));
            w.end_object();
        }
        w.end_array();
        w.end_object();
        emit(out, doc);
        return;
    }
    std::vector<std::vector<std::string>> rows{{"TOPIC", "PARTITIONS", "ID"}};
    for (const TopicSummary& t : topics) {
        rows.push_back(
            {escape_text(t.name), std::to_string(t.partitions), std::to_string(t.topic_id)});
    }
    write_table(out, rows);
}

void write_deleted_topic(std::ostream& out, std::string_view topic, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object().key("deleted").string(topic).end_object();
        emit(out, doc);
        return;
    }
    out << "deleted topic " << escape_text(topic) << '\n';
}

void write_published(std::ostream& out, std::string_view topic,
                     const std::vector<RecordMetadata>& records, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("topic").string(topic);
        w.key("records").begin_array();
        for (const RecordMetadata& r : records) {
            w.begin_object();
            w.key("partition").number(static_cast<std::uint64_t>(r.partition));
            w.key("offset").number(r.offset);
            w.key("ack_level").string(to_string(r.ack_level));
            w.end_object();
        }
        w.end_array();
        w.end_object();
        emit(out, doc);
        return;
    }
    for (const RecordMetadata& r : records) {
        out << escape_text(topic) << '/' << r.partition << '@' << r.offset << ' '
            << to_string(r.ack_level) << '\n';
    }
}

void write_message(std::ostream& out, const Message& m, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("topic").string(m.topic);
        w.key("partition").number(static_cast<std::uint64_t>(m.partition));
        w.key("offset").number(m.offset);
        w.key("timestamp_ms").number(m.timestamp_ms);
        w.key("key");
        if (m.key) {
            w.string(*m.key);
        } else {
            w.null();
        }
        w.key("headers").begin_array();
        for (const Header& h : m.headers) {
            w.begin_object().key("name").string(h.name).key("value").string(h.value).end_object();
        }
        w.end_array();
        w.key("value").string(m.value);
        w.end_object();
        emit(out, doc);
        return;
    }
    out << escape_text(m.topic) << '/' << m.partition << '@' << m.offset;
    if (m.key) {
        out << " key=" << escape_text(*m.key);
    }
    for (const Header& h : m.headers) {
        out << ' ' << escape_text(h.name) << '=' << escape_text(h.value);
    }
    out << ": " << escape_text(m.value) << '\n';
}

void write_group(std::ostream& out, const GroupInfo& g, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("group").string(g.group);
        w.key("generation").number(g.generation);
        w.key("members").begin_array();
        for (const GroupMember& m : g.members) {
            w.begin_object();
            w.key("member_id").string(m.member_id);
            w.key("lease_remaining_ms")
                .number(static_cast<std::uint64_t>(m.lease_remaining.count()));
            w.key("topics").begin_array();
            for (const std::string& t : m.topics) {
                w.string(t);
            }
            w.end_array();
            w.key("assignment").begin_array();
            for (const TopicPartition& tp : m.assignment) {
                w.begin_object()
                    .key("topic")
                    .string(tp.topic)
                    .key("partition")
                    .number(static_cast<std::uint64_t>(tp.partition))
                    .end_object();
            }
            w.end_array();
            w.end_object();
        }
        w.end_array();
        w.key("positions").begin_array();
        for (const GroupPosition& p : g.positions) {
            w.begin_object();
            w.key("topic").string(p.topic);
            w.key("partition").number(static_cast<std::uint64_t>(p.partition));
            w.key("committed");
            json_optional(w, p.committed);
            w.key("metadata").string(p.metadata);
            w.key("high_watermark").number(p.high_watermark);
            w.key("lag");
            json_optional(w, p.lag);
            w.end_object();
        }
        w.end_array();
        w.end_object();
        emit(out, doc);
        return;
    }
    write_table(out, {{"group", escape_text(g.group)},
                      {"generation", g.members.empty() ? std::string("- (no members)")
                                                       : std::to_string(g.generation)},
                      {"members", std::to_string(g.members.size())}});
    if (!g.members.empty()) {
        out << '\n';
        std::vector<std::vector<std::string>> rows{{"MEMBER", "LEASE LEFT", "ASSIGNMENT"}};
        for (const GroupMember& m : g.members) {
            std::string assignment;
            for (const TopicPartition& tp : m.assignment) {
                assignment += (assignment.empty() ? "" : ", ") + escape_text(tp.topic) + "/"
                              + std::to_string(tp.partition);
            }
            rows.push_back({m.member_id, format_duration_ms(m.lease_remaining.count()),
                            assignment.empty() ? "-" : assignment});
        }
        write_table(out, rows);
    }
    out << '\n';
    std::vector<std::vector<std::string>> rows{{"PARTITION", "COMMITTED", "HIGH WATERMARK", "LAG"}};
    for (const GroupPosition& p : g.positions) {
        rows.push_back({escape_text(p.topic) + "/" + std::to_string(p.partition),
                        optional_number(p.committed), std::to_string(p.high_watermark),
                        optional_number(p.lag)});
    }
    write_table(out, rows);
}

void write_reset(std::ostream& out, std::string_view group,
                 const std::vector<OffsetCommit>& positions, bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("group").string(group);
        w.key("positions").begin_array();
        for (const OffsetCommit& p : positions) {
            w.begin_object()
                .key("topic")
                .string(p.topic)
                .key("partition")
                .number(static_cast<std::uint64_t>(p.partition))
                .key("offset")
                .number(p.offset)
                .end_object();
        }
        w.end_array();
        w.end_object();
        emit(out, doc);
        return;
    }
    for (const OffsetCommit& p : positions) {
        out << "group " << escape_text(group) << ": " << escape_text(p.topic) << '/' << p.partition
            << " now reads from offset " << p.offset << '\n';
    }
}

void write_error(std::ostream& err, std::string_view code, std::string_view message, int exit_code,
                 bool json) {
    if (json) {
        std::string doc;
        JsonWriter w(doc);
        w.begin_object();
        w.key("error").begin_object();
        w.key("code").string(code);
        w.key("message").string(message);
        w.key("exit_code").number(static_cast<std::uint64_t>(exit_code));
        w.end_object();
        w.end_object();
        emit(err, doc);
        return;
    }
    err << "rivetctl: error: " << message << '\n';
}

}  // namespace rivet::cli
