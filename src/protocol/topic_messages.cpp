#include "protocol/topic_messages.hpp"

#include <string_view>

#include "base/try.hpp"

namespace rivet::protocol {
namespace {

// Encoded sizes of the smallest list elements, for body::read_count.
constexpr std::size_t kMinPartitionStatusSize = 4 + 8 + 8 + 1 + 8;
constexpr std::size_t kMinTopicSummarySize = body::kMinStringSize + 8 + 4;

Status check_name(std::string_view field, const std::string& name) {
    return body::check_size(field, name.size(), kMaxNameSize);
}

Status check_retention(std::string_view field, std::int64_t value) {
    if (value != kUnlimited && value <= 0) {
        return make_error(ErrorCode::invalid_argument,
                          "{} must be {} (unlimited) or positive, got {}", field, kUnlimited,
                          value);
    }
    return {};
}

void write_durability(ByteWriter& out, Durability d) {
    body::write_enum(out, d);
}
void write_i64(ByteWriter& out, std::int64_t v) {
    out.i64(v);
}
void write_u64(ByteWriter& out, std::uint64_t v) {
    out.u64(v);
}
void write_u32(ByteWriter& out, std::uint32_t v) {
    out.u32(v);
}
Result<Durability> read_durability(ByteReader& in) {
    return body::read_enum<Durability>(in);
}
Result<std::int64_t> read_i64(ByteReader& in) {
    return in.i64();
}
Result<std::uint64_t> read_u64(ByteReader& in) {
    return in.u64();
}
Result<std::uint32_t> read_u32(ByteReader& in) {
    return in.u32();
}

void write_config(ByteWriter& out, const TopicConfig& c) {
    body::write_enum(out, c.durability);
    out.i64(c.retention_ms);
    out.i64(c.retention_bytes);
    out.u64(c.segment_bytes);
    out.i64(c.segment_ms);
    out.u32(c.max_batch_bytes);
}

Result<TopicConfig> read_config(ByteReader& in) {
    TopicConfig c;
    RIVET_ASSIGN_OR_RETURN(c.durability, body::read_enum<Durability>(in));
    RIVET_ASSIGN_OR_RETURN(c.retention_ms, in.i64());
    RIVET_ASSIGN_OR_RETURN(c.retention_bytes, in.i64());
    RIVET_ASSIGN_OR_RETURN(c.segment_bytes, in.u64());
    RIVET_ASSIGN_OR_RETURN(c.segment_ms, in.i64());
    RIVET_ASSIGN_OR_RETURN(c.max_batch_bytes, in.u32());
    return c;
}

void write_overrides(ByteWriter& out, const TopicConfigOverrides& c) {
    body::write_optional(out, c.durability, write_durability);
    body::write_optional(out, c.retention_ms, write_i64);
    body::write_optional(out, c.retention_bytes, write_i64);
    body::write_optional(out, c.segment_bytes, write_u64);
    body::write_optional(out, c.segment_ms, write_i64);
    body::write_optional(out, c.max_batch_bytes, write_u32);
}

Result<TopicConfigOverrides> read_overrides(ByteReader& in) {
    TopicConfigOverrides c;
    RIVET_ASSIGN_OR_RETURN(c.durability, body::read_optional<Durability>(in, read_durability));
    RIVET_ASSIGN_OR_RETURN(c.retention_ms, body::read_optional<std::int64_t>(in, read_i64));
    RIVET_ASSIGN_OR_RETURN(c.retention_bytes, body::read_optional<std::int64_t>(in, read_i64));
    RIVET_ASSIGN_OR_RETURN(c.segment_bytes, body::read_optional<std::uint64_t>(in, read_u64));
    RIVET_ASSIGN_OR_RETURN(c.segment_ms, body::read_optional<std::int64_t>(in, read_i64));
    RIVET_ASSIGN_OR_RETURN(c.max_batch_bytes, body::read_optional<std::uint32_t>(in, read_u32));
    return c;
}

void write_partition_status(ByteWriter& out, const PartitionStatus& p) {
    out.u32(p.index);
    out.u64(p.log_start_offset);
    out.u64(p.high_watermark);
    body::write_enum(out, p.state);
    out.u64(p.size_bytes);
}

Result<PartitionStatus> read_partition_status(ByteReader& in) {
    PartitionStatus p;
    RIVET_ASSIGN_OR_RETURN(p.index, in.u32());
    RIVET_ASSIGN_OR_RETURN(p.log_start_offset, in.u64());
    RIVET_ASSIGN_OR_RETURN(p.high_watermark, in.u64());
    RIVET_ASSIGN_OR_RETURN(p.state, body::read_enum<PartitionState>(in));
    RIVET_ASSIGN_OR_RETURN(p.size_bytes, in.u64());
    return p;
}

void write_summary(ByteWriter& out, const TopicSummary& t) {
    out.string16(t.name);
    out.u64(t.topic_id);
    out.u32(t.partitions);
}

Result<TopicSummary> read_summary(ByteReader& in) {
    TopicSummary t;
    RIVET_ASSIGN_OR_RETURN(t.name, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(t.topic_id, in.u64());
    RIVET_ASSIGN_OR_RETURN(t.partitions, in.u32());
    return t;
}

Result<TopicDescription> read_description(ByteReader& in) {
    TopicDescription m;
    RIVET_ASSIGN_OR_RETURN(m.topic_id, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.name, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.config, read_config(in));
    RIVET_ASSIGN_OR_RETURN(m.partitions, body::read_list<PartitionStatus>(
                                             in, kMaxPartitionsPerTopic, kMinPartitionStatusSize,
                                             read_partition_status));
    return m;
}

Result<CreateTopicRequest> read_create(ByteReader& in) {
    CreateTopicRequest m;
    RIVET_ASSIGN_OR_RETURN(m.name, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.partitions, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.config, read_overrides(in));
    return m;
}

Result<AlterTopicConfigRequest> read_alter(ByteReader& in) {
    AlterTopicConfigRequest m;
    RIVET_ASSIGN_OR_RETURN(m.name, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.config, read_overrides(in));
    return m;
}

Result<CreatePartitionsRequest> read_create_partitions(ByteReader& in) {
    CreatePartitionsRequest m;
    RIVET_ASSIGN_OR_RETURN(m.name, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.partitions, in.u32());
    return m;
}

template <typename Request>
Result<Request> read_named(ByteReader& in) {
    Request m;
    RIVET_ASSIGN_OR_RETURN(m.name, body::read_string(in, kMaxNameSize));
    return m;
}

Result<ListTopicsRequest> read_list_request(ByteReader& in) {
    ListTopicsRequest m;
    RIVET_ASSIGN_OR_RETURN(m.prefix, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.start_after, body::read_string(in, kMaxNameSize));
    return m;
}

Result<ListTopicsResponse> read_list_response(ByteReader& in) {
    ListTopicsResponse m;
    RIVET_ASSIGN_OR_RETURN(m.more, in.boolean());
    RIVET_ASSIGN_OR_RETURN(m.topics, body::read_list<TopicSummary>(
                                         in, kMaxListedTopics, kMinTopicSummarySize, read_summary));
    return m;
}

}  // namespace

Status TopicConfig::validate() const {
    RIVET_TRY(body::check_enum("durability", durability, Durability::os_buffered));
    RIVET_TRY(check_retention("retention_ms", retention_ms));
    return check_retention("retention_bytes", retention_bytes);
}

Status TopicConfigOverrides::validate() const {
    if (durability) {
        RIVET_TRY(body::check_enum("durability", *durability, Durability::os_buffered));
    }
    if (retention_ms) {
        RIVET_TRY(check_retention("retention_ms", *retention_ms));
    }
    if (retention_bytes) {
        RIVET_TRY(check_retention("retention_bytes", *retention_bytes));
    }
    return {};
}

Status PartitionStatus::validate() const {
    RIVET_TRY(body::check_enum("partition state", state, PartitionState::failed));
    if (log_start_offset > high_watermark) {
        return make_error(ErrorCode::invalid_argument,
                          "partition {}: log start offset {} is above the high watermark {}", index,
                          log_start_offset, high_watermark);
    }
    return {};
}

Status TopicDescription::validate() const {
    RIVET_TRY(check_name("topic name", name));
    RIVET_TRY(config.validate());
    RIVET_TRY(body::check_count("partitions", partitions.size(), kMaxPartitionsPerTopic));
    for (std::size_t i = 0; i < partitions.size(); ++i) {
        if (partitions[i].index != i) {
            return make_error(ErrorCode::invalid_argument,
                              "partition entry {} describes partition {}", i, partitions[i].index);
        }
        RIVET_TRY(partitions[i].validate());
    }
    return {};
}

void TopicDescription::encode(ByteWriter& out) const {
    out.u64(topic_id);
    out.string16(name);
    write_config(out, config);
    body::write_list(out, partitions, write_partition_status);
}

Result<TopicDescription> TopicDescription::decode(ByteSpan body) {
    return body::decode_body<TopicDescription>(body, "topic description", read_description);
}

Status CreateTopicRequest::validate() const {
    RIVET_TRY(check_name("topic name", name));
    return config.validate();
}

void CreateTopicRequest::encode(ByteWriter& out) const {
    out.string16(name);
    out.u32(partitions);
    write_overrides(out, config);
}

Result<CreateTopicRequest> CreateTopicRequest::decode(ByteSpan body) {
    return body::decode_body<CreateTopicRequest>(body, "CreateTopic request", read_create);
}

Status AlterTopicConfigRequest::validate() const {
    RIVET_TRY(check_name("topic name", name));
    return config.validate();
}

void AlterTopicConfigRequest::encode(ByteWriter& out) const {
    out.string16(name);
    write_overrides(out, config);
}

Result<AlterTopicConfigRequest> AlterTopicConfigRequest::decode(ByteSpan body) {
    return body::decode_body<AlterTopicConfigRequest>(body, "AlterTopicConfig request", read_alter);
}

Status CreatePartitionsRequest::validate() const {
    return check_name("topic name", name);
}

void CreatePartitionsRequest::encode(ByteWriter& out) const {
    out.string16(name);
    out.u32(partitions);
}

Result<CreatePartitionsRequest> CreatePartitionsRequest::decode(ByteSpan body) {
    return body::decode_body<CreatePartitionsRequest>(body, "CreatePartitions request",
                                                      read_create_partitions);
}

Status DeleteTopicRequest::validate() const {
    return check_name("topic name", name);
}

void DeleteTopicRequest::encode(ByteWriter& out) const {
    out.string16(name);
}

Result<DeleteTopicRequest> DeleteTopicRequest::decode(ByteSpan body) {
    return body::decode_body<DeleteTopicRequest>(body, "DeleteTopic request",
                                                 read_named<DeleteTopicRequest>);
}

Status DescribeTopicRequest::validate() const {
    return check_name("topic name", name);
}

void DescribeTopicRequest::encode(ByteWriter& out) const {
    out.string16(name);
}

Result<DescribeTopicRequest> DescribeTopicRequest::decode(ByteSpan body) {
    return body::decode_body<DescribeTopicRequest>(body, "DescribeTopic request",
                                                   read_named<DescribeTopicRequest>);
}

Status ListTopicsRequest::validate() const {
    RIVET_TRY(check_name("prefix", prefix));
    return check_name("start_after", start_after);
}

void ListTopicsRequest::encode(ByteWriter& out) const {
    out.string16(prefix);
    out.string16(start_after);
}

Result<ListTopicsRequest> ListTopicsRequest::decode(ByteSpan body) {
    return body::decode_body<ListTopicsRequest>(body, "ListTopics request", read_list_request);
}

Status ListTopicsResponse::validate() const {
    RIVET_TRY(body::check_count("topics", topics.size(), kMaxListedTopics));
    for (const TopicSummary& topic : topics) {
        RIVET_TRY(check_name("topic name", topic.name));
    }
    RIVET_TRY(body::check_strictly_ascending(
        "topics", topics, [](const TopicSummary& t) -> const std::string& { return t.name; }));
    if (more && topics.empty()) {
        return make_error(ErrorCode::invalid_argument, "more topics promised after an empty page");
    }
    return {};
}

void ListTopicsResponse::encode(ByteWriter& out) const {
    out.boolean(more);
    body::write_list(out, topics, write_summary);
}

Result<ListTopicsResponse> ListTopicsResponse::decode(ByteSpan body) {
    return body::decode_body<ListTopicsResponse>(body, "ListTopics response", read_list_response);
}

}  // namespace rivet::protocol
