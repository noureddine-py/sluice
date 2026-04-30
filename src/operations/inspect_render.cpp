// Text and JSON output of rivet-admin inspect. The JSON schema is documented
// in docs/operations/rivet-admin.md, "inspect --json"; keep the two in step.

#include <chrono>
#include <format>

#include "operations/inspect.hpp"
#include "operations/json_writer.hpp"
#include "storage/repair.hpp"

namespace rivet::operations {
namespace {

// ------------------------------------------------------------ shared text

std::string time_text(std::int64_t ms) {
    // Timestamps from 1970 to 2100 are shown as dates too.
    constexpr std::int64_t kYear2100Ms = 4'102'444'800'000;
    if (ms < 0 || ms > kYear2100Ms) {
        return std::to_string(ms);
    }
    const std::chrono::sys_time<std::chrono::milliseconds> t{std::chrono::milliseconds(ms)};
    return std::format("{} ({:%FT%TZ})", ms, t);
}

std::string hex32(std::uint32_t v) {
    return std::format("{:#010x}", v);
}

std::string action_name(std::uint8_t action) {
    if (action >= 1 && action <= 6) {
        return std::string(storage::to_string(static_cast<storage::RepairAction>(action)));
    }
    return std::format("unknown action {}", action);
}

void hex_dump(std::string& out, std::uint64_t begin, ByteSpan bytes) {
    constexpr std::size_t kPerLine = 16;
    for (std::size_t i = 0; i < bytes.size(); i += kPerLine) {
        std::string hex;
        std::string text;
        for (std::size_t j = i; j < i + kPerLine; ++j) {
            if (j < bytes.size()) {
                const auto b = std::to_integer<std::uint8_t>(bytes[j]);
                hex += std::format("{:02x} ", b);
                text.push_back(b >= 0x20 && b < 0x7F ? static_cast<char>(b) : '.');
            } else {
                hex += "   ";
            }
        }
        out += std::format("    {:>10}  {} {}\n", begin + i, hex, text);
    }
}

std::string hex_string(ByteSpan bytes) {
    std::string out;
    out.reserve(bytes.size() * 2);
    for (const std::byte b : bytes) {
        out += std::format("{:02x}", std::to_integer<std::uint8_t>(b));
    }
    return out;
}

std::string stop_text(const std::optional<DecodeStop>& stop) {
    return stop ? std::format("decoding stopped at byte {}: {}", stop->position, stop->reason)
                : std::string("decoded to the end");
}

std::string verdict_text(const std::string& verdict, std::string_view accepted) {
    return verdict.empty() ? std::string(accepted) : verdict;
}

// ------------------------------------------------------------ text

void text_batch(std::string& out, const BatchSummary& b, std::string_view indent) {
    out += std::format("{}@{:<10} {:>8} B  offsets {}..{} ({} records)  ts {}..{}  {}{}  crc {}\n",
                       indent, b.position, b.length, b.base_offset, b.last_offset, b.record_count,
                       b.first_timestamp_ms, b.max_timestamp_ms, b.compression,
                       b.producer
                           ? std::format("  producer {} epoch {} seq {}", b.producer->producer_id,
                                         b.producer->producer_epoch, b.producer->base_sequence)
                           : std::string(),
                       hex32(b.crc));
    for (const RecordSummary& r : b.records) {
        out += std::format("{}    offset {} ts {}{} value {} B \"{}\"{}\n", indent, r.offset,
                           r.timestamp_ms,
                           r.key_size ? std::format(" key {} B \"{}\"", *r.key_size, r.key)
                                      : std::string(" no key"),
                           r.value_size, r.value,
                           r.headers > 0 ? std::format(" headers {}", r.headers) : std::string());
    }
    if (!b.records_problem.empty()) {
        out += std::format("{}    records stop: {}\n", indent, b.records_problem);
    }
}

void text_range(std::string& out, const DamagedRange& d, std::string_view indent) {
    out += std::format("{}bytes [{}, {}) ({} bytes): {}; {}\n", indent, d.begin, d.end,
                       d.end - d.begin, d.reason,
                       d.valid_batch_after ? std::format("a valid batch starts at {}", d.end)
                                           : std::string("no valid batch follows"));
}

void text_segment(std::string& out, const SegmentReport& r) {
    const SegmentHeaderFields& h = r.header;
    out += std::format("  file size  {} bytes\n", r.file_size);
    if (h.complete) {
        out += std::format(
            "  header     magic {} ({}), version {}, flags {:#06x}{}, base offset {}, "
            "created {}, reserved {}, checksum {} (computed {})\n",
            magic_text(h.magic), hex32(h.magic), h.version, h.flags,
            r.follows_gap ? " (follows_gap)" : "", h.base_offset, time_text(h.created_ms),
            h.reserved, hex32(h.stored_crc), hex32(h.computed_crc));
    } else {
        out += std::format("  header     incomplete: {}\n", stop_text(h.stop));
    }
    out += std::format("  verdict    {}\n", verdict_text(r.header_problem, "header accepted"));
    out += std::format("  batches    {} valid, {} records, {} bytes", r.batches, r.records,
                       r.valid_bytes);
    if (r.first_offset.has_value() && r.last_offset.has_value()) {
        out += std::format(", offsets {}..{}", *r.first_offset, *r.last_offset);
    }
    out += "\n";
    if (r.around) {
        const AroundWindow& a = *r.around;
        out += std::format("  around byte {}: ", a.position);
        if (const auto& c = a.containing; c.has_value()) {
            out += "inside a valid batch\n";
            text_batch(out, *c, "    ");
        } else if (const auto& d = a.damage; d.has_value()) {
            out += "inside a damaged range\n";
            text_range(out, *d, "    ");
        } else if (a.where == "header") {
            out += "inside the segment header\n";
        } else if (a.where == "end") {
            out += std::format("past the end of the file ({} bytes)\n", r.file_size);
        } else {
            out += "beyond the part of the file scanned\n";
        }
        if (a.before) {
            out += "  valid batch before:\n";
            text_batch(out, *a.before, "    ");
        } else {
            out += "  valid batch before: none\n";
        }
        if (a.after) {
            out += "  valid batch after:\n";
            text_batch(out, *a.after, "    ");
        } else {
            out += "  valid batch after: none\n";
        }
        out += std::format("  bytes [{}, {}):\n", a.dump_begin, a.dump_begin + a.dump.size());
        hex_dump(out, a.dump_begin, a.dump);
    } else if (!r.listed.empty()) {
        out += std::format(
            "  listing    {} of {} batches{}\n", r.listed.size(), r.batches,
            r.records_listed > 0 ? std::format(", {} records", r.records_listed) : std::string());
        for (const BatchSummary& b : r.listed) {
            text_batch(out, b, "    ");
        }
    }
    for (const DamagedRange& d : r.damage) {
        out += "  damage     ";
        text_range(out, d, "");
    }
    for (const OffsetJump& j : r.jumps) {
        out += std::format("  jump       the batch at byte {} starts at offset {}, {} expected\n",
                           j.position, j.found, j.expected);
    }
}

void text_entries(std::string& out, std::uint64_t base,
                  const std::vector<IndexEntryFields>& entries, std::uint64_t present) {
    out += std::format("  entries    {} present{}\n", present,
                       entries.size() < present ? std::format(", first {} listed", entries.size())
                                                : std::string());
    for (std::size_t i = 0; i < entries.size(); ++i) {
        const IndexEntryFields& e = entries[i];
        out += std::format("    [{}] offset {} (+{}) at byte {}, max timestamp {}\n", i,
                           base + e.relative_offset, e.relative_offset, e.position,
                           e.max_timestamp_ms);
    }
}

void text_agreement(std::string& out, const Agreement& a) {
    if (!a.segment_present) {
        out += std::format("  log        {}\n",
                           a.problem.empty() ? std::string("not checked") : a.problem);
        return;
    }
    out += std::format("  log        segment {} bytes, valid data ends at {}: {}\n", a.segment_size,
                       a.valid_end, a.problem.empty() ? std::string("agrees") : a.problem);
}

void text_index(std::string& out, const IndexReport& r) {
    const IndexFields& f = r.fields;
    out += std::format("  file size  {} bytes\n", r.file_size);
    if (f.header_complete) {
        out += std::format(
            "  header     magic {} ({}), version {}, flags {:#06x}, base offset {}, "
            "{} entries, segment size {}, header checksum {} (computed {}), "
            "entries checksum {} (computed {})\n",
            magic_text(f.magic), hex32(f.magic), f.version, f.flags, f.base_offset, f.entry_count,
            f.segment_size, hex32(f.stored_header_crc), hex32(f.computed_header_crc),
            hex32(f.stored_entries_crc), hex32(f.computed_entries_crc));
        text_entries(out, r.name_base_offset.value_or(f.base_offset), f.entries, f.entries_present);
    }
    out += std::format("  fields     {}\n", stop_text(f.stop));
    out += std::format("  verdict    {}\n", verdict_text(r.verdict, "rivetd accepts it"));
    text_agreement(out, r.agreement);
}

void text_checkpoint(std::string& out, const CheckpointReport& r) {
    const CheckpointFields& f = r.fields;
    out += std::format("  file size  {} bytes\n", r.file_size);
    if (f.header_complete) {
        out += std::format(
            "  header     magic {} ({}), version {}, flags {:#06x}, base offset {}, "
            "durable size {}, next offset {}\n",
            magic_text(f.magic), hex32(f.magic), f.version, f.flags, f.base_offset, f.durable_size,
            f.next_offset);
        text_entries(out, r.name_base_offset.value_or(f.base_offset), f.entries, f.entries_present);
        out +=
            std::format("  producers  {} present of {}\n", f.producers_present, f.producer_count);
        for (const ProducerBatchFields& p : f.producers) {
            out +=
                std::format("    producer {} epoch {} seq {}: offsets {}.. ({} records)\n",
                            p.producer_id, p.epoch, p.base_sequence, p.base_offset, p.record_count);
        }
        if (f.crc_present) {
            out += std::format("  checksum   {} (computed {})\n", hex32(f.stored_crc),
                               hex32(f.computed_crc));
        }
    }
    out += std::format("  fields     {}\n", stop_text(f.stop));
    out += std::format("  verdict    {}\n", verdict_text(r.verdict, "rivetd accepts it"));
    out += std::format("  segment    {}\n", r.for_active_segment
                                                ? "the partition's last (active) segment"
                                                : "not the partition's last segment");
    text_agreement(out, r.agreement);
}

void text_intent(std::string& out, const RepairIntentReport& r) {
    const RepairIntentFields& f = r.fields;
    out += std::format("  file size  {} bytes\n", r.file_size);
    if (f.header_complete) {
        out += std::format("  header     magic {} ({}), version {}, flags {:#06x}\n",
                           magic_text(f.magic), hex32(f.magic), f.version, f.flags);
    }
    if (f.quarantine) {
        out += std::format("  quarantine {}\n", *f.quarantine);
    }
    out += std::format("  steps      {} recorded, {} present", f.step_count, f.steps_present);
    if (r.verdict.empty()) {
        out += std::format(": {} done, {} pending, {} blocked", r.done, r.pending, r.blocked);
    }
    out += "\n";
    for (std::size_t i = 0; i < r.steps.size(); ++i) {
        const RepairStepReport& s = r.steps[i];
        const std::string what =
            s.description.empty()
                ? std::format("{} source {} target {} bytes [{}, {})", action_name(s.fields.action),
                              s.fields.source, s.fields.target, s.fields.begin, s.fields.end)
                : s.description;
        out += std::format("    [{}] {:<8} {}{}\n", i,
                           s.status ? to_string(*s.status) : std::string_view("?"), what,
                           s.note.empty() ? std::string() : " (" + s.note + ")");
    }
    if (f.crc_present) {
        out += std::format("  checksum   {} (computed {})\n", hex32(f.stored_crc),
                           hex32(f.computed_crc));
    }
    out += std::format("  fields     {}\n", stop_text(f.stop));
    out += std::format("  verdict    {}\n",
                       verdict_text(r.verdict, "decodes; rivet-admin repair --apply resumes it"));
}

void text_snapshot(std::string& out, const SnapshotReport& r) {
    const SnapshotHeaderFields& h = r.header;
    out += std::format("  file size  {} bytes\n", r.file_size);
    if (h.complete) {
        out += std::format(
            "  header     magic {} ({}), version {}, flags {:#06x}, applied offset {}, "
            "payload {} bytes ({} present), checksum {} (computed {})\n",
            magic_text(h.magic), hex32(h.magic), h.version, h.flags, h.applied_offset,
            h.payload_length, h.payload_present, hex32(h.stored_payload_crc),
            hex32(h.computed_payload_crc));
    }
    out += std::format("  fields     {}\n", stop_text(h.stop));
    out += std::format("  verdict    {}\n", verdict_text(r.verdict, "rivetd accepts it"));
    if (!r.verdict.empty()) {
        return;
    }
    out += std::format("  state      next topic id {}, incarnation {}, {} topics, {} positions\n",
                       r.next_topic_id, r.incarnation, r.topic_count, r.position_count);
    for (const TopicSummary& t : r.topics) {
        out += std::format(
            "    topic {} \"{}\": {} partitions, {}, {}, segment_bytes {}, "
            "created {}\n",
            t.id, t.name, t.partitions, t.state, t.durability, t.segment_bytes,
            time_text(t.created_ms));
    }
    for (const PositionSummary& p : r.positions) {
        out += std::format("    group \"{}\" topic {}/{}: offset {}, generation {}, committed {}\n",
                           p.group, p.topic_id, p.partition, p.offset, p.generation,
                           time_text(p.commit_time_ms));
    }
}

void text_metadata_log(std::string& out, const MetadataLogReport& r) {
    out += std::format("  log        {} segments, offsets {}..{}, {} entries\n", r.segments,
                       r.log_start_offset, r.log_end_offset, r.entries);
    for (const MetadataEntrySummary& e : r.listed) {
        out += std::format("    {:>8}  {:<21} {}\n", e.offset, e.type_name, e.summary);
    }
    if (r.listed.size() < r.entries) {
        out += std::format("    ({} more entries not listed)\n", r.entries - r.listed.size());
    }
    for (const Finding& f : r.findings) {
        out +=
            std::format("  {:<10} {}{}: {}\n", to_string(f.severity), f.path,
                        f.position ? std::format(" @{}", *f.position) : std::string(), f.message);
    }
}

void text_format(std::string& out, const FormatReport& r) {
    out += std::format("  content    \"{}\"\n  expected   \"{}\"\n  verdict    {}\n", r.content,
                       r.expected, r.matches ? "this build reads it" : "another layout version");
}

// ------------------------------------------------------------ JSON

void json_stop(JsonWriter& w, const std::optional<DecodeStop>& stop) {
    w.key("stop");
    if (stop) {
        w.begin_object();
        w.key("position").number(stop->position);
        w.key("reason").string(stop->reason);
        w.end_object();
    } else {
        w.null();
    }
}

void json_optional(JsonWriter& w, std::string_view key, const std::optional<std::uint64_t>& v) {
    w.key(key);
    if (v) {
        w.number(*v);
    } else {
        w.null();
    }
}

void json_text_or_null(JsonWriter& w, std::string_view key, const std::string& v) {
    w.key(key);
    if (v.empty()) {
        w.null();
    } else {
        w.string(v);
    }
}

void json_batch(JsonWriter& w, const BatchSummary& b, bool with_records) {
    w.begin_object();
    w.key("position").number(b.position);
    w.key("length").number(std::uint64_t{b.length});
    w.key("base_offset").number(b.base_offset);
    w.key("last_offset").number(b.last_offset);
    w.key("record_count").number(std::uint64_t{b.record_count});
    w.key("first_timestamp_ms").number(b.first_timestamp_ms);
    w.key("max_timestamp_ms").number(b.max_timestamp_ms);
    w.key("attributes").number(std::uint64_t{b.attributes});
    w.key("compression").string(b.compression);
    w.key("producer");
    if (b.producer) {
        w.begin_object();
        w.key("id").number(b.producer->producer_id);
        w.key("epoch").number(std::uint64_t{b.producer->producer_epoch});
        w.key("base_sequence").number(std::uint64_t{b.producer->base_sequence});
        w.end_object();
    } else {
        w.null();
    }
    w.key("crc").number(std::uint64_t{b.crc});
    if (with_records) {
        w.key("records").begin_array();
        for (const RecordSummary& r : b.records) {
            w.begin_object();
            w.key("offset").number(r.offset);
            w.key("timestamp_ms").number(r.timestamp_ms);
            w.key("key_size");
            if (r.key_size) {
                w.number(std::uint64_t{*r.key_size});
            } else {
                w.null();
            }
            w.key("key").string(r.key);
            w.key("value_size").number(std::uint64_t{r.value_size});
            w.key("value").string(r.value);
            w.key("headers").number(std::uint64_t{r.headers});
            w.end_object();
        }
        w.end_array();
        json_text_or_null(w, "records_problem", b.records_problem);
    }
    w.end_object();
}

void json_range(JsonWriter& w, const DamagedRange& d) {
    w.begin_object();
    w.key("begin").number(d.begin);
    w.key("end").number(d.end);
    w.key("reason").string(d.reason);
    w.key("valid_batch_after").boolean(d.valid_batch_after);
    w.end_object();
}

void json_batch_or_null(JsonWriter& w, std::string_view key, const std::optional<BatchSummary>& b) {
    w.key(key);
    if (b) {
        json_batch(w, *b, false);
    } else {
        w.null();
    }
}

void json_segment(JsonWriter& w, const SegmentReport& r, bool with_records) {
    const SegmentHeaderFields& h = r.header;
    w.key("file_size").number(r.file_size);
    json_optional(w, "name_base_offset", r.name_base_offset);
    w.key("header").begin_object();
    w.key("complete").boolean(h.complete);
    w.key("magic").string(magic_text(h.magic));
    w.key("version").number(std::uint64_t{h.version});
    w.key("flags").number(std::uint64_t{h.flags});
    w.key("follows_gap").boolean(r.follows_gap);
    w.key("base_offset").number(h.base_offset);
    w.key("created_ms").number(h.created_ms);
    w.key("reserved").number(std::uint64_t{h.reserved});
    w.key("stored_crc").number(std::uint64_t{h.stored_crc});
    w.key("computed_crc").number(std::uint64_t{h.computed_crc});
    json_text_or_null(w, "problem", r.header_problem);
    json_stop(w, h.stop);
    w.end_object();
    w.key("batches").number(r.batches);
    w.key("records").number(r.records);
    w.key("valid_bytes").number(r.valid_bytes);
    json_optional(w, "first_offset", r.first_offset);
    json_optional(w, "last_offset", r.last_offset);
    w.key("listed").begin_array();
    for (const BatchSummary& b : r.listed) {
        json_batch(w, b, with_records);
    }
    w.end_array();
    w.key("listing_truncated").boolean(!r.around && r.listed.size() < r.batches);
    w.key("damage").begin_array();
    for (const DamagedRange& d : r.damage) {
        json_range(w, d);
    }
    w.end_array();
    w.key("offset_jumps").begin_array();
    for (const OffsetJump& j : r.jumps) {
        w.begin_object();
        w.key("position").number(j.position);
        w.key("expected").number(j.expected);
        w.key("found").number(j.found);
        w.end_object();
    }
    w.end_array();
    w.key("scan_cut_short").boolean(r.scan_cut_short);
    w.key("around");
    if (r.around) {
        const AroundWindow& a = *r.around;
        w.begin_object();
        w.key("position").number(a.position);
        w.key("where").string(a.where);
        json_batch_or_null(w, "containing", a.containing);
        w.key("damage");
        if (a.damage) {
            json_range(w, *a.damage);
        } else {
            w.null();
        }
        json_batch_or_null(w, "before", a.before);
        json_batch_or_null(w, "after", a.after);
        w.key("dump").begin_object();
        w.key("begin").number(a.dump_begin);
        w.key("end").number(a.dump_begin + a.dump.size());
        w.key("hex").string(hex_string(a.dump));
        w.end_object();
        w.end_object();
    } else {
        w.null();
    }
}

void json_entries(JsonWriter& w, std::uint64_t base, const std::vector<IndexEntryFields>& entries,
                  std::uint64_t present, const std::optional<std::uint64_t>& non_monotonic) {
    w.key("entries_present").number(present);
    w.key("entries").begin_array();
    for (const IndexEntryFields& e : entries) {
        w.begin_object();
        w.key("relative_offset").number(std::uint64_t{e.relative_offset});
        w.key("offset").number(base + e.relative_offset);
        w.key("position").number(std::uint64_t{e.position});
        w.key("max_timestamp_ms").number(e.max_timestamp_ms);
        w.end_object();
    }
    w.end_array();
    w.key("listing_truncated").boolean(entries.size() < present);
    json_optional(w, "first_non_monotonic", non_monotonic);
}

void json_agreement(JsonWriter& w, const Agreement& a) {
    w.key("agreement").begin_object();
    w.key("segment_present").boolean(a.segment_present);
    w.key("segment_size").number(a.segment_size);
    w.key("valid_end").number(a.valid_end);
    json_text_or_null(w, "problem", a.problem);
    w.end_object();
}

void json_index(JsonWriter& w, const IndexReport& r) {
    const IndexFields& f = r.fields;
    w.key("file_size").number(r.file_size);
    json_optional(w, "name_base_offset", r.name_base_offset);
    w.key("header").begin_object();
    w.key("complete").boolean(f.header_complete);
    w.key("magic").string(magic_text(f.magic));
    w.key("version").number(std::uint64_t{f.version});
    w.key("flags").number(std::uint64_t{f.flags});
    w.key("base_offset").number(f.base_offset);
    w.key("entry_count").number(std::uint64_t{f.entry_count});
    w.key("segment_size").number(std::uint64_t{f.segment_size});
    w.key("stored_header_crc").number(std::uint64_t{f.stored_header_crc});
    w.key("computed_header_crc").number(std::uint64_t{f.computed_header_crc});
    w.key("stored_entries_crc").number(std::uint64_t{f.stored_entries_crc});
    w.key("computed_entries_crc").number(std::uint64_t{f.computed_entries_crc});
    w.end_object();
    json_entries(w, r.name_base_offset.value_or(f.base_offset), f.entries, f.entries_present,
                 f.first_non_monotonic);
    w.key("trailing_bytes").number(f.trailing_bytes);
    json_stop(w, f.stop);
    json_text_or_null(w, "verdict", r.verdict);
    json_agreement(w, r.agreement);
}

void json_checkpoint(JsonWriter& w, const CheckpointReport& r) {
    const CheckpointFields& f = r.fields;
    w.key("file_size").number(r.file_size);
    json_optional(w, "name_base_offset", r.name_base_offset);
    w.key("header").begin_object();
    w.key("complete").boolean(f.header_complete);
    w.key("magic").string(magic_text(f.magic));
    w.key("version").number(std::uint64_t{f.version});
    w.key("flags").number(std::uint64_t{f.flags});
    w.key("base_offset").number(f.base_offset);
    w.key("durable_size").number(f.durable_size);
    w.key("next_offset").number(f.next_offset);
    w.end_object();
    w.key("entry_count").number(std::uint64_t{f.entry_count});
    json_entries(w, r.name_base_offset.value_or(f.base_offset), f.entries, f.entries_present,
                 f.first_non_monotonic);
    w.key("producer_count").number(std::uint64_t{f.producer_count});
    w.key("producers_present").number(f.producers_present);
    w.key("producers").begin_array();
    for (const ProducerBatchFields& p : f.producers) {
        w.begin_object();
        w.key("producer_id").number(p.producer_id);
        w.key("epoch").number(std::uint64_t{p.epoch});
        w.key("base_sequence").number(std::uint64_t{p.base_sequence});
        w.key("base_offset").number(p.base_offset);
        w.key("record_count").number(std::uint64_t{p.record_count});
        w.end_object();
    }
    w.end_array();
    w.key("crc_present").boolean(f.crc_present);
    w.key("stored_crc").number(std::uint64_t{f.stored_crc});
    w.key("computed_crc").number(std::uint64_t{f.computed_crc});
    w.key("trailing_bytes").number(f.trailing_bytes);
    json_stop(w, f.stop);
    json_text_or_null(w, "verdict", r.verdict);
    w.key("for_active_segment").boolean(r.for_active_segment);
    json_agreement(w, r.agreement);
}

void json_intent(JsonWriter& w, const RepairIntentReport& r) {
    const RepairIntentFields& f = r.fields;
    w.key("file_size").number(r.file_size);
    w.key("header").begin_object();
    w.key("complete").boolean(f.header_complete);
    w.key("magic").string(magic_text(f.magic));
    w.key("version").number(std::uint64_t{f.version});
    w.key("flags").number(std::uint64_t{f.flags});
    w.end_object();
    w.key("quarantine");
    if (f.quarantine) {
        w.string(*f.quarantine);
    } else {
        w.null();
    }
    w.key("step_count").number(std::uint64_t{f.step_count});
    w.key("steps_present").number(f.steps_present);
    w.key("steps").begin_array();
    for (const RepairStepReport& s : r.steps) {
        w.begin_object();
        w.key("action").string(action_name(s.fields.action));
        w.key("source").number(s.fields.source);
        w.key("target").number(s.fields.target);
        w.key("begin").number(s.fields.begin);
        w.key("end").number(s.fields.end);
        w.key("header_flags").number(std::uint64_t{s.fields.header_flags});
        w.key("header_base_offset").number(s.fields.header_base_offset);
        w.key("header_created_ms").number(s.fields.header_created_ms);
        w.key("crc").number(std::uint64_t{s.fields.crc});
        json_text_or_null(w, "description", s.description);
        w.key("status");
        if (s.status) {
            w.string(to_string(*s.status));
        } else {
            w.null();
        }
        json_text_or_null(w, "note", s.note);
        w.end_object();
    }
    w.end_array();
    w.key("listing_truncated").boolean(r.steps.size() < f.steps_present);
    w.key("done").number(std::uint64_t{r.done});
    w.key("pending").number(std::uint64_t{r.pending});
    w.key("blocked").number(std::uint64_t{r.blocked});
    w.key("crc_present").boolean(f.crc_present);
    w.key("stored_crc").number(std::uint64_t{f.stored_crc});
    w.key("computed_crc").number(std::uint64_t{f.computed_crc});
    w.key("trailing_bytes").number(f.trailing_bytes);
    json_stop(w, f.stop);
    json_text_or_null(w, "verdict", r.verdict);
}

void json_snapshot(JsonWriter& w, const SnapshotReport& r) {
    const SnapshotHeaderFields& h = r.header;
    w.key("file_size").number(r.file_size);
    w.key("header").begin_object();
    w.key("complete").boolean(h.complete);
    w.key("magic").string(magic_text(h.magic));
    w.key("version").number(std::uint64_t{h.version});
    w.key("flags").number(std::uint64_t{h.flags});
    w.key("applied_offset").number(h.applied_offset);
    w.key("payload_length").number(std::uint64_t{h.payload_length});
    w.key("payload_present").number(h.payload_present);
    w.key("stored_payload_crc").number(std::uint64_t{h.stored_payload_crc});
    w.key("computed_payload_crc").number(std::uint64_t{h.computed_payload_crc});
    w.end_object();
    w.key("trailing_bytes").number(h.trailing_bytes);
    json_stop(w, h.stop);
    json_text_or_null(w, "verdict", r.verdict);
    w.key("state");
    if (!r.verdict.empty()) {
        w.null();
        return;
    }
    w.begin_object();
    w.key("next_topic_id").number(r.next_topic_id);
    w.key("incarnation").number(r.incarnation);
    w.key("topic_count").number(std::uint64_t{r.topic_count});
    w.key("position_count").number(std::uint64_t{r.position_count});
    w.key("topics").begin_array();
    for (const TopicSummary& t : r.topics) {
        w.begin_object();
        w.key("id").number(t.id);
        w.key("name").string(t.name);
        w.key("partitions").number(std::uint64_t{t.partitions});
        w.key("state").string(t.state);
        w.key("durability").string(t.durability);
        w.key("retention_ms");
        if (t.retention_ms) {
            w.number(*t.retention_ms);
        } else {
            w.null();
        }
        json_optional(w, "retention_bytes", t.retention_bytes);
        w.key("segment_bytes").number(t.segment_bytes);
        w.key("segment_ms").number(t.segment_ms);
        w.key("max_batch_bytes").number(std::uint64_t{t.max_batch_bytes});
        w.key("created_ms").number(t.created_ms);
        w.end_object();
    }
    w.end_array();
    w.key("positions").begin_array();
    for (const PositionSummary& p : r.positions) {
        w.begin_object();
        w.key("group").string(p.group);
        w.key("topic_id").number(p.topic_id);
        w.key("partition").number(std::uint64_t{p.partition});
        w.key("offset").number(p.offset);
        w.key("generation").number(p.generation);
        w.key("metadata").string(p.metadata);
        w.key("commit_time_ms").number(p.commit_time_ms);
        w.end_object();
    }
    w.end_array();
    w.end_object();
}

void json_entry(JsonWriter& w, const MetadataEntrySummary& e) {
    w.begin_object();
    w.key("offset").number(e.offset);
    w.key("type").number(std::uint64_t{e.type});
    w.key("type_name").string(e.type_name);
    w.key("decodes").boolean(e.decodes);
    w.key("summary").string(e.summary);
    w.end_object();
}

void json_metadata_log(JsonWriter& w, const MetadataLogReport& r) {
    w.key("segments").number(std::uint64_t{r.segments});
    w.key("log_start_offset").number(r.log_start_offset);
    w.key("log_end_offset").number(r.log_end_offset);
    w.key("entries").number(r.entries);
    w.key("listed").begin_array();
    for (const MetadataEntrySummary& e : r.listed) {
        json_entry(w, e);
    }
    w.end_array();
    w.key("listing_truncated").boolean(r.listed.size() < r.entries);
    w.key("first_undecodable");
    if (r.first_undecodable) {
        json_entry(w, *r.first_undecodable);
    } else {
        w.null();
    }
    w.key("findings").begin_array();
    for (const Finding& f : r.findings) {
        w.begin_object();
        w.key("severity").string(to_string(f.severity));
        w.key("path").string(f.path);
        json_optional(w, "position", f.position);
        w.key("message").string(f.message);
        w.end_object();
    }
    w.end_array();
}

void json_format(JsonWriter& w, const FormatReport& r) {
    w.key("content").string(r.content);
    w.key("expected").string(r.expected);
    w.key("matches").boolean(r.matches);
}

// The member of the top-level object that holds the body.
std::string_view body_key(InspectKind kind) {
    switch (kind) {
        case InspectKind::repair_intent:
            return "repair_intent";
        case InspectKind::metadata_log:
            return "metadata_log";
        default:
            return to_string(kind);
    }
}

}  // namespace

std::string render_text(const InspectReport& report) {
    std::string out = std::format(
        "rivet-admin inspect {}: {}{}\n", report.relative, to_string(report.kind),
        report.data_dir.empty() ? std::string(" (not inside a data directory; no lock taken)")
        : report.locked         ? std::string()
                                : std::string(" (not locked)"));
    struct Text {
        std::string& out;
        void operator()(const SegmentReport& r) const { text_segment(out, r); }
        void operator()(const IndexReport& r) const { text_index(out, r); }
        void operator()(const CheckpointReport& r) const { text_checkpoint(out, r); }
        void operator()(const RepairIntentReport& r) const { text_intent(out, r); }
        void operator()(const SnapshotReport& r) const { text_snapshot(out, r); }
        void operator()(const MetadataLogReport& r) const { text_metadata_log(out, r); }
        void operator()(const FormatReport& r) const { text_format(out, r); }
    };
    std::visit(Text{out}, report.body);
    if (report.problems.empty()) {
        out += "  result: well-formed and consistent\n";
    } else {
        out += std::format("  result: {} problem{}\n", report.problems.size(),
                           report.problems.size() == 1 ? "" : "s");
        for (const std::string& p : report.problems) {
            out += "    " + p + "\n";
        }
    }
    return out;
}

std::string render_json(const InspectReport& report) {
    std::string out;
    JsonWriter w(out);
    w.begin_object();
    w.key("schema_version").number(std::uint64_t{1});
    w.key("tool").string("rivet-admin inspect");
    w.key("path").string(report.path.string());
    w.key("data_dir");
    if (report.data_dir.empty()) {
        w.null();
    } else {
        w.string(report.data_dir.string());
    }
    w.key("relative").string(report.relative);
    w.key("locked").boolean(report.locked);
    w.key("kind").string(to_string(report.kind));
    w.key("clean").boolean(report.clean());
    w.key("problems").begin_array();
    for (const std::string& p : report.problems) {
        w.string(p);
    }
    w.end_array();
    w.key(body_key(report.kind)).begin_object();
    struct Json {
        JsonWriter& w;
        void operator()(const SegmentReport& r) const { json_segment(w, r, r.with_records); }
        void operator()(const IndexReport& r) const { json_index(w, r); }
        void operator()(const CheckpointReport& r) const { json_checkpoint(w, r); }
        void operator()(const RepairIntentReport& r) const { json_intent(w, r); }
        void operator()(const SnapshotReport& r) const { json_snapshot(w, r); }
        void operator()(const MetadataLogReport& r) const { json_metadata_log(w, r); }
        void operator()(const FormatReport& r) const { json_format(w, r); }
    };
    std::visit(Json{w}, report.body);
    w.end_object();
    w.end_object();
    out.push_back('\n');
    return out;
}

}  // namespace rivet::operations
