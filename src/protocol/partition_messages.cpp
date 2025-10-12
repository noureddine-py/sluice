#include "protocol/partition_messages.hpp"

#include <string_view>

#include "base/checked.hpp"
#include "base/try.hpp"
#include "protocol/body_codec.hpp"

namespace rivet::protocol {
namespace {

Status check_topic(const std::string& topic) {
    return body::check_size("topic name", topic.size(), kMaxNameSize);
}

Status check_offsets(std::uint64_t log_start_offset, std::uint64_t high_watermark) {
    if (log_start_offset > high_watermark) {
        return make_error(ErrorCode::invalid_argument,
                          "log start offset {} is above the high watermark {}", log_start_offset,
                          high_watermark);
    }
    return {};
}

Result<PublishRequest> read_publish(ByteReader& in) {
    PublishRequest m;
    RIVET_ASSIGN_OR_RETURN(m.topic, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.partition, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.batch, in.bytes32(kMaxPayloadSize));
    return m;
}

Result<PublishResponse> read_publish_response(ByteReader& in) {
    PublishResponse m;
    RIVET_ASSIGN_OR_RETURN(m.base_offset, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.record_count, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.ack_level, body::read_enum<AckLevel>(in));
    return m;
}

Result<FetchRequest> read_fetch(ByteReader& in) {
    FetchRequest m;
    RIVET_ASSIGN_OR_RETURN(m.topic, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.partition, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.offset, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.max_bytes, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.max_wait_ms, in.u32());
    return m;
}

Result<FetchResponse> read_fetch_response(ByteReader& in) {
    FetchResponse m;
    RIVET_ASSIGN_OR_RETURN(m.log_start_offset, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.high_watermark, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.batches, in.bytes32(kMaxPayloadSize));
    return m;
}

Result<ListOffsetsRequest> read_list_offsets(ByteReader& in) {
    ListOffsetsRequest m;
    RIVET_ASSIGN_OR_RETURN(m.topic, body::read_string(in, kMaxNameSize));
    RIVET_ASSIGN_OR_RETURN(m.partition, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.query, body::read_enum<OffsetQuery>(in));
    if (m.query == OffsetQuery::timestamp) {
        RIVET_ASSIGN_OR_RETURN(m.timestamp_ms, in.i64());
    }
    return m;
}

Result<std::uint64_t> read_u64(ByteReader& in) {
    return in.u64();
}

Result<ListOffsetsResponse> read_list_offsets_response(ByteReader& in) {
    ListOffsetsResponse m;
    RIVET_ASSIGN_OR_RETURN(m.offset, body::read_optional<std::uint64_t>(in, read_u64));
    RIVET_ASSIGN_OR_RETURN(m.log_start_offset, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.high_watermark, in.u64());
    return m;
}

}  // namespace

Status PublishRequest::validate() const {
    RIVET_TRY(check_topic(topic));
    if (batch.empty()) {
        return make_error(ErrorCode::invalid_argument, "publish carries no record batch");
    }
    return body::check_size("record batch", batch.size(), kMaxPayloadSize);
}

void PublishRequest::encode(ByteWriter& out) const {
    out.string16(topic);
    out.u32(partition);
    out.bytes32(batch);
}

Result<PublishRequest> PublishRequest::decode(ByteSpan body) {
    return body::decode_body<PublishRequest>(body, "Publish request", read_publish);
}

Status PublishResponse::validate() const {
    RIVET_TRY(body::check_enum("ack_level", ack_level, AckLevel::durable));
    if (record_count == 0) {
        return make_error(ErrorCode::invalid_argument, "acknowledged batch has no records");
    }
    if (!checked_add<std::uint64_t>(base_offset, record_count)) {
        return make_error(ErrorCode::invalid_argument,
                          "base offset {} plus {} records overflows the offset range", base_offset,
                          record_count);
    }
    return {};
}

void PublishResponse::encode(ByteWriter& out) const {
    out.u64(base_offset);
    out.u32(record_count);
    body::write_enum(out, ack_level);
}

Result<PublishResponse> PublishResponse::decode(ByteSpan body) {
    return body::decode_body<PublishResponse>(body, "Publish response", read_publish_response);
}

Status FetchRequest::validate() const {
    RIVET_TRY(check_topic(topic));
    if (max_wait_ms > kMaxFetchWaitMs) {
        return make_error(ErrorCode::invalid_argument, "max_wait_ms {} exceeds {}", max_wait_ms,
                          kMaxFetchWaitMs);
    }
    return {};
}

void FetchRequest::encode(ByteWriter& out) const {
    out.string16(topic);
    out.u32(partition);
    out.u64(offset);
    out.u32(max_bytes);
    out.u32(max_wait_ms);
}

Result<FetchRequest> FetchRequest::decode(ByteSpan body) {
    return body::decode_body<FetchRequest>(body, "Fetch request", read_fetch);
}

Status FetchResponse::validate() const {
    RIVET_TRY(check_offsets(log_start_offset, high_watermark));
    return body::check_size("fetched batches", batches.size(), kMaxPayloadSize);
}

void FetchResponse::encode(ByteWriter& out) const {
    out.u64(log_start_offset);
    out.u64(high_watermark);
    out.bytes32(batches);
}

Result<FetchResponse> FetchResponse::decode(ByteSpan body) {
    return body::decode_body<FetchResponse>(body, "Fetch response", read_fetch_response);
}

Status ListOffsetsRequest::validate() const {
    RIVET_TRY(check_topic(topic));
    RIVET_TRY(body::check_enum("query", query, OffsetQuery::timestamp));
    if (query != OffsetQuery::timestamp && timestamp_ms != 0) {
        return make_error(ErrorCode::invalid_argument,
                          "timestamp_ms is set but the query is not by timestamp");
    }
    return {};
}

void ListOffsetsRequest::encode(ByteWriter& out) const {
    out.string16(topic);
    out.u32(partition);
    body::write_enum(out, query);
    if (query == OffsetQuery::timestamp) {
        out.i64(timestamp_ms);
    }
}

Result<ListOffsetsRequest> ListOffsetsRequest::decode(ByteSpan body) {
    return body::decode_body<ListOffsetsRequest>(body, "ListOffsets request", read_list_offsets);
}

Status ListOffsetsResponse::validate() const {
    return check_offsets(log_start_offset, high_watermark);
}

void ListOffsetsResponse::encode(ByteWriter& out) const {
    body::write_optional(out, offset, [](ByteWriter& o, std::uint64_t v) { o.u64(v); });
    out.u64(log_start_offset);
    out.u64(high_watermark);
}

Result<ListOffsetsResponse> ListOffsetsResponse::decode(ByteSpan body) {
    return body::decode_body<ListOffsetsResponse>(body, "ListOffsets response",
                                                  read_list_offsets_response);
}

}  // namespace rivet::protocol
