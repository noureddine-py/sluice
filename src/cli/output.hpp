#pragma once

// rivetctl's result output: aligned text for people, JSON for programs. The
// JSON shapes are part of the CLI's interface (docs/operations/rivetctl.md):
// fields are only ever added. Keys, values and names are bytes; JSON output
// escapes every byte outside printable ASCII as \u00XX, text output as \xHH.

#include <cstdint>
#include <iosfwd>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/client.hpp>
#include <rivet/producer.hpp>
#include <rivet/types.hpp>

namespace rivet::cli {

// 7d, 1h, 90s, 500ms; "unlimited" for -1.
[[nodiscard]] std::string format_duration_ms(std::int64_t ms);
// 64MiB, 1500; "unlimited" for -1.
[[nodiscard]] std::string format_size(std::int64_t bytes);
// Printable ASCII as is, '\\' doubled, anything else as \xHH.
[[nodiscard]] std::string escape_text(std::string_view bytes);

void write_status(std::ostream& out, const ServerStatus& status, std::string_view server,
                  bool json);
void write_topic(std::ostream& out, const TopicInfo& topic, bool json);
void write_topic_list(std::ostream& out, const std::vector<TopicSummary>& topics, bool json);
void write_deleted_topic(std::ostream& out, std::string_view topic, bool json);
void write_published(std::ostream& out, std::string_view topic,
                     const std::vector<RecordMetadata>& records, bool json);
// One line per message.
void write_message(std::ostream& out, const Message& message, bool json);
void write_group(std::ostream& out, const GroupInfo& group, bool json);
void write_reset(std::ostream& out, std::string_view group,
                 const std::vector<OffsetCommit>& positions, bool json);

// An error, on `err`: "rivetctl: error: ..." or a JSON object.
void write_error(std::ostream& err, std::string_view code, std::string_view message, int exit_code,
                 bool json);

}  // namespace rivet::cli
