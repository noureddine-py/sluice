#include "operations/record_export.hpp"

#include <format>

#include "base/try.hpp"
#include "operations/catalog_reader.hpp"
#include "operations/json_writer.hpp"

namespace rivet::operations {

namespace fs = std::filesystem;

Result<ExportSummary> export_records(io::FileSystem& fs, const fs::path& root,
                                     const ExportRequest& request,
                                     const std::function<void(std::string_view line)>& emit) {
    if (request.to_offset && *request.to_offset <= request.from_offset) {
        return make_error(ErrorCode::invalid_argument, "--to {} must be greater than --from {}",
                          *request.to_offset, request.from_offset);
    }
    RIVET_ASSIGN_OR_RETURN(const auto lock, open_data_directory(fs, root, request.take_lock));
    ExportSummary summary;
    RIVET_ASSIGN_OR_RETURN(const CatalogView catalog, read_catalog(fs, root, summary.findings));
    const catalog::TopicInfo* topic = catalog.state.find_topic(request.topic);
    if (topic == nullptr || topic->state != catalog::TopicState::active) {
        return make_error(ErrorCode::not_found, "topic '{}' does not exist in {}{}", request.topic,
                          root.string(),
                          catalog.usable ? "" : " (the catalog is damaged; run verify)");
    }
    if (request.partition && *request.partition >= topic->partitions) {
        return make_error(ErrorCode::not_found, "topic '{}' has {} partitions; there is no {}",
                          request.topic, topic->partitions, *request.partition);
    }
    const std::uint32_t first = request.partition.value_or(0);
    const std::uint32_t last = request.partition ? *request.partition + 1 : topic->partitions;

    std::string line;
    for (std::uint32_t p = first; p < last; ++p) {
        const BatchVisitor visit = [&](std::uint64_t, const record::BatchHeader& header,
                                       ByteSpan batch) -> Result<bool> {
            if (header.next_offset() <= request.from_offset) {
                return true;
            }
            record::RecordIterator records(batch, header);
            for (;;) {
                RIVET_ASSIGN_OR_RETURN(const auto rec, records.next());
                if (!rec) {
                    return true;
                }
                if (rec->offset < request.from_offset) {
                    continue;
                }
                if (request.to_offset && rec->offset >= *request.to_offset) {
                    return false;
                }
                line.clear();
                JsonWriter w(line);
                w.begin_object();
                w.key("topic").string(topic->name);
                w.key("partition").number(std::uint64_t{p});
                w.key("offset").number(rec->offset);
                w.key("timestamp_ms").number(rec->timestamp_ms);
                w.key("key");
                if (rec->key) {
                    w.base64(*rec->key);
                } else {
                    w.null();
                }
                w.key("value").base64(rec->value);
                w.key("headers").begin_array();
                for (const record::HeaderView& h : rec->headers) {
                    w.begin_object();
                    w.key("name").base64(as_bytes(h.name));
                    w.key("value").base64(h.value);
                    w.end_object();
                }
                w.end_array();
                w.end_object();
                emit(line);
                ++summary.records;
            }
        };
        const fs::path rel = fs::path("topics") / std::to_string(topic->id) / std::to_string(p);
        RIVET_ASSIGN_OR_RETURN(const PartitionScan scan,
                               scan_partition(fs, root, rel,
                                              {.check_indexes = false,
                                               .first_offset = request.from_offset,
                                               .stop_at_damage = true},
                                              summary.findings, &visit));
        (void)scan;
    }
    // Only damage is worth reporting from an export; repairs startup would
    // make (torn tails, leftovers) do not change what was exported.
    std::erase_if(summary.findings, [](const Finding& f) { return f.severity != Severity::error; });
    return summary;
}

}  // namespace rivet::operations
