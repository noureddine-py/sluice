#include "client/wire.hpp"

#include <algorithm>
#include <format>
#include <optional>
#include <string>
#include <utility>

#include "base/try.hpp"

namespace rivet::client {
namespace {

protocol::Durability to_wire(Durability durability) noexcept {
    return durability == Durability::fsync ? protocol::Durability::fsync
                                           : protocol::Durability::os_buffered;
}

Durability from_wire(protocol::Durability durability) noexcept {
    return durability == protocol::Durability::fsync ? Durability::fsync : Durability::os_buffered;
}

std::string copy_of(ByteSpan bytes) {
    return std::string(as_string_view(bytes));
}

}  // namespace

protocol::TopicConfigOverrides to_wire(const TopicSettings& settings) {
    protocol::TopicConfigOverrides out;
    if (settings.durability) {
        out.durability = to_wire(*settings.durability);
    }
    out.retention_ms = settings.retention_ms;
    out.retention_bytes = settings.retention_bytes;
    out.segment_bytes = settings.segment_bytes;
    out.segment_ms = settings.segment_ms;
    out.max_batch_bytes = settings.max_batch_bytes;
    return out;
}

TopicInfo from_wire(const protocol::TopicDescription& description) {
    TopicInfo info;
    info.topic_id = description.topic_id;
    info.name = description.name;
    info.config = TopicConfig{.durability = from_wire(description.config.durability),
                              .retention_ms = description.config.retention_ms,
                              .retention_bytes = description.config.retention_bytes,
                              .segment_bytes = description.config.segment_bytes,
                              .segment_ms = description.config.segment_ms,
                              .max_batch_bytes = description.config.max_batch_bytes};
    info.partitions.reserve(description.partitions.size());
    for (const protocol::PartitionStatus& p : description.partitions) {
        info.partitions.push_back(PartitionInfo{
            .index = p.index,
            .log_start_offset = p.log_start_offset,
            .high_watermark = p.high_watermark,
            .state = p.state == protocol::PartitionState::healthy ? PartitionState::healthy
                                                                  : PartitionState::failed,
            .size_bytes = p.size_bytes});
    }
    return info;
}

TopicPage from_wire(const protocol::ListTopicsResponse& response) {
    TopicPage page;
    page.more = response.more;
    page.topics.reserve(response.topics.size());
    for (const protocol::TopicSummary& t : response.topics) {
        page.topics.push_back(
            TopicSummary{.name = t.name, .topic_id = t.topic_id, .partitions = t.partitions});
    }
    return page;
}

PublishResult from_wire(const protocol::PublishResponse& response) {
    return PublishResult{.base_offset = response.base_offset,
                         .record_count = response.record_count,
                         .ack_level = response.ack_level == protocol::AckLevel::durable
                                          ? AckLevel::durable
                                          : AckLevel::written};
}

protocol::OffsetQuery to_wire(OffsetQuery::Kind kind) noexcept {
    switch (kind) {
        case OffsetQuery::Kind::earliest:
            return protocol::OffsetQuery::earliest;
        case OffsetQuery::Kind::latest:
            return protocol::OffsetQuery::latest;
        case OffsetQuery::Kind::timestamp:
            return protocol::OffsetQuery::timestamp;
    }
    return protocol::OffsetQuery::earliest;
}

PartitionOffsets from_wire(const protocol::ListOffsetsResponse& response) {
    return PartitionOffsets{.offset = response.offset,
                            .log_start_offset = response.log_start_offset,
                            .high_watermark = response.high_watermark};
}

GroupMembership from_wire(const protocol::JoinGroupResponse& response) {
    GroupMembership membership;
    membership.member_id = response.member_id;
    membership.generation = response.generation;
    membership.session_timeout = std::chrono::milliseconds(response.session_timeout_ms);
    for (const protocol::TopicAssignment& topic : response.assignment) {
        for (const std::uint32_t partition : topic.partitions) {
            membership.assignment.push_back(
                TopicPartition{.topic = topic.topic, .partition = partition});
        }
    }
    // The wire sets are sorted by topic, then partition: already in order.
    return membership;
}

std::vector<CommittedOffset> from_wire(const protocol::FetchCommittedOffsetsResponse& response) {
    std::vector<CommittedOffset> out;
    out.reserve(response.entries.size());
    for (const protocol::CommittedOffset& e : response.entries) {
        out.push_back(CommittedOffset{.topic = e.topic,
                                      .partition = e.partition,
                                      .offset = e.offset,
                                      .metadata = e.metadata});
    }
    return out;
}

ServerStatus from_wire(const protocol::ServerStatusResponse& response) {
    return ServerStatus{.server_version = response.server_version,
                        .incarnation = response.incarnation,
                        .uptime = std::chrono::milliseconds(response.uptime_ms),
                        .ready = response.ready,
                        .not_ready_reasons = response.not_ready_reasons};
}

GroupInfo from_wire(std::string_view group, const protocol::DescribeGroupResponse& response) {
    GroupInfo info;
    info.group = std::string(group);
    info.generation = response.generation;
    for (const protocol::GroupMember& m : response.members) {
        GroupMember member{.member_id = m.member_id,
                           .lease_remaining = std::chrono::milliseconds(m.lease_remaining_ms),
                           .topics = m.topics,
                           .assignment = {}};
        for (const protocol::TopicAssignment& a : m.assignment) {
            for (const std::uint32_t partition : a.partitions) {
                member.assignment.push_back(
                    TopicPartition{.topic = a.topic, .partition = partition});
            }
        }
        info.members.push_back(std::move(member));
    }
    for (const protocol::GroupPosition& p : response.positions) {
        info.positions.push_back(GroupPosition{.topic = p.topic,
                                               .partition = p.partition,
                                               .committed = p.committed,
                                               .metadata = p.metadata,
                                               .high_watermark = p.high_watermark,
                                               .lag = p.lag});
    }
    return info;
}

std::vector<std::string> subscription_set(std::span<const std::string> topics) {
    std::vector<std::string> out(topics.begin(), topics.end());
    std::ranges::sort(out);
    const auto [first, last] = std::ranges::unique(out);
    out.erase(first, last);
    return out;
}

std::vector<protocol::TopicPartition> partition_set(std::span<const TopicPartition> partitions) {
    std::vector<TopicPartition> sorted(partitions.begin(), partitions.end());
    std::ranges::sort(sorted);
    const auto [first, last] = std::ranges::unique(sorted);
    sorted.erase(first, last);
    std::vector<protocol::TopicPartition> out;
    out.reserve(sorted.size());
    for (TopicPartition& p : sorted) {
        out.push_back(
            protocol::TopicPartition{.topic = std::move(p.topic), .partition = p.partition});
    }
    return out;
}

Result<std::vector<protocol::CommitEntry>> commit_set(std::span<const OffsetCommit> offsets) {
    std::vector<protocol::CommitEntry> out;
    out.reserve(offsets.size());
    for (const OffsetCommit& o : offsets) {
        out.push_back(protocol::CommitEntry{.topic = o.topic,
                                            .partition = o.partition,
                                            .offset = o.offset,
                                            .metadata = o.metadata});
    }
    const auto key = [](const protocol::CommitEntry& e) {
        return std::pair<const std::string&, std::uint32_t>(e.topic, e.partition);
    };
    std::ranges::sort(out, [&key](const auto& a, const auto& b) { return key(a) < key(b); });
    const auto duplicate = std::ranges::adjacent_find(
        out, [&key](const auto& a, const auto& b) { return key(a) == key(b); });
    if (duplicate != out.end()) {
        return make_error(ErrorCode::invalid_argument,
                          "partition {} of topic {} is committed twice", duplicate->partition,
                          duplicate->topic);
    }
    return out;
}

record::BatchLimits client_batch_limits(std::uint32_t max_batch_bytes) noexcept {
    using L = record::BatchLimits;
    return record::BatchLimits{
        .max_batch_bytes =
            std::clamp(max_batch_bytes, static_cast<std::uint32_t>(record::kBatchHeaderSize + 1),
                       L::kMaxBatchBytesCap),
        .max_records = L::kMaxRecordsCap,
        .max_value_bytes = L::kMaxValueBytesCap,
        .max_key_bytes = L::kMaxShortFieldCap,
        .max_headers = L::kMaxHeadersCap,
        .max_header_name_bytes = L::kMaxShortFieldCap,
        .max_header_value_bytes = L::kMaxShortFieldCap,
        .max_metadata_bytes = L::kMaxMetadataBytesCap,
        .max_uncompressed_bytes = L::kMaxUncompressedBytesCap,
    };
}

std::size_t encoded_record_size(const Record& record) noexcept {
    // Matches BatchBuilder::add: length, attributes, timestamp, optional key,
    // header count and headers, value length and value.
    std::size_t size = 4 + 1 + 8 + 2 + 4 + record.value.size();
    if (record.key) {
        size += 2 + record.key->size();
    }
    for (const Header& h : record.headers) {
        size += 4 + h.name.size() + h.value.size();
    }
    return size;
}

Status add_record(record::BatchBuilder& builder, const Record& record, std::int64_t now_ms) {
    std::vector<record::HeaderInput> headers;
    headers.reserve(record.headers.size());
    for (const Header& h : record.headers) {
        headers.push_back(record::HeaderInput{.name = h.name, .value = as_bytes(h.value)});
    }
    record::RecordInput input;
    if (record.key) {
        input.key = as_bytes(*record.key);
    }
    input.value = as_bytes(record.value);
    input.headers = headers;
    input.timestamp_ms = record.timestamp_ms.value_or(now_ms);
    return builder.add(input);
}

Result<Bytes> encode_batch(std::span<const Record> records, std::int64_t now_ms) {
    if (records.empty()) {
        return Error(ErrorCode::invalid_argument, "a batch needs at least one record");
    }
    record::BatchBuilder builder(client_batch_limits(record::BatchLimits::kMaxBatchBytesCap));
    for (std::size_t i = 0; i < records.size(); ++i) {
        if (Status added = add_record(builder, records[i], now_ms); !added.ok()) {
            // A full builder means the batch as a whole is too large.
            return Error(ErrorCode::record_too_large,
                         std::format("record {}: {}", i, added.error().message()));
        }
    }
    return builder.finish();
}

Result<std::vector<Message>> decode_messages(std::string_view topic, std::uint32_t partition,
                                             std::uint64_t start_offset, ByteSpan batches) {
    constexpr ErrorCode kCode = ErrorCode::protocol_error;
    std::vector<Message> out;
    while (!batches.empty()) {
        RIVET_ASSIGN_OR_RETURN(
            const record::BatchHeader header,
            record::decode_batch_header(batches, record::BatchLimits::kMaxBatchBytesCap, kCode));
        if (header.batch_length > batches.size()) {
            return make_error(kCode, "fetched batch at offset {} declares {} bytes, {} remain",
                              header.base_offset, header.batch_length, batches.size());
        }
        const ByteSpan batch = batches.first(header.batch_length);
        RIVET_TRY(record::verify_batch_checksum(batch, header, kCode));
        // Views from a compressed batch alias the iterator's buffer: every
        // field is copied into the Message before the next record is read.
        record::RecordIterator records(batch, header, kCode,
                                       record::BatchLimits::kMaxUncompressedBytesCap);
        for (;;) {
            RIVET_ASSIGN_OR_RETURN(const std::optional<record::RecordView> next, records.next());
            if (!next) {
                break;
            }
            const record::RecordView& view = *next;
            if (view.offset < start_offset) {
                continue;  // the first batch may begin before the requested offset
            }
            if (!out.empty() && view.offset <= out.back().offset) {
                return make_error(kCode, "fetched offset {} does not follow offset {}", view.offset,
                                  out.back().offset);
            }
            Message m;
            m.topic = std::string(topic);
            m.partition = partition;
            m.offset = view.offset;
            m.timestamp_ms = view.timestamp_ms;
            if (view.key) {
                m.key = copy_of(*view.key);
            }
            m.headers.reserve(view.headers.size());
            for (const record::HeaderView& h : view.headers) {
                m.headers.push_back(Header{.name = std::string(h.name), .value = copy_of(h.value)});
            }
            m.value = copy_of(view.value);
            out.push_back(std::move(m));
        }
        batches = batches.subspan(header.batch_length);
    }
    return out;
}

}  // namespace rivet::client
