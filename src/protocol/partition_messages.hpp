#pragma once

// Requests addressed to one partition (docs/contracts/wire-protocol.md,
// section 12.3): Publish, Fetch and ListOffsets. Codec shape: see
// body_codec.hpp.
//
// Record data is not copied. PublishRequest::batch and FetchResponse::batches
// are views: after decode() they alias the decoded body, and for encode() they
// alias the caller's buffer. A caller that keeps such a message keeps that
// buffer alive with it. Equality compares the bytes viewed.

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/body_codec.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

// The level a publish reached when it was acknowledged (delivery.md §4).
enum class AckLevel : std::uint8_t { written = 1, durable = 2 };

enum class OffsetQuery : std::uint8_t {
    earliest = 1,   // the log start offset
    latest = 2,     // the high watermark
    timestamp = 3,  // the first offset whose record timestamp is >= timestamp_ms
};

inline constexpr std::uint32_t kMaxFetchWaitMs = 30'000;

struct PublishResponse {
    std::uint64_t base_offset = 0;  // record i of the batch has offset base_offset + i
    std::uint32_t record_count = 0;
    AckLevel ack_level{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<PublishResponse> decode(ByteSpan body);

    friend bool operator==(const PublishResponse&, const PublishResponse&) = default;
};

struct PublishRequest {
    static constexpr MessageType kType = MessageType::publish;
    using Response = PublishResponse;

    std::string topic{};
    std::uint32_t partition = 0;
    // One encoded record batch. The codec only requires it to be present; the
    // server validates it with record::validate_batch.
    ByteSpan batch{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<PublishRequest> decode(ByteSpan body);

    friend bool operator==(const PublishRequest& a, const PublishRequest& b) {
        return a.topic == b.topic && a.partition == b.partition
               && as_string_view(a.batch) == as_string_view(b.batch);
    }
};

struct FetchResponse {
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;  // at least log_start_offset
    // Whole batches, concatenated; empty when there is nothing to return. The
    // first batch may begin before the requested offset (delivery.md §11).
    ByteSpan batches{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<FetchResponse> decode(ByteSpan body);

    friend bool operator==(const FetchResponse& a, const FetchResponse& b) {
        return a.log_start_offset == b.log_start_offset && a.high_watermark == b.high_watermark
               && as_string_view(a.batches) == as_string_view(b.batches);
    }
};

struct FetchRequest {
    static constexpr MessageType kType = MessageType::fetch;
    using Response = FetchResponse;

    std::string topic{};
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;       // the first offset wanted
    std::uint32_t max_bytes = 0;    // byte budget; see delivery.md §11 for the first batch
    std::uint32_t max_wait_ms = 0;  // how long to wait at the high watermark; <= kMaxFetchWaitMs

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<FetchRequest> decode(ByteSpan body);

    friend bool operator==(const FetchRequest&, const FetchRequest&) = default;
};

struct ListOffsetsResponse {
    // Absent only for a timestamp query that no visible record satisfies.
    std::optional<std::uint64_t> offset{};
    std::uint64_t log_start_offset = 0;
    std::uint64_t high_watermark = 0;  // at least log_start_offset

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<ListOffsetsResponse> decode(ByteSpan body);

    friend bool operator==(const ListOffsetsResponse&, const ListOffsetsResponse&) = default;
};

struct ListOffsetsRequest {
    static constexpr MessageType kType = MessageType::list_offsets;
    using Response = ListOffsetsResponse;

    std::string topic{};
    std::uint32_t partition = 0;
    OffsetQuery query{};
    std::int64_t timestamp_ms = 0;  // used, and encoded, only by OffsetQuery::timestamp; else 0

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<ListOffsetsRequest> decode(ByteSpan body);

    friend bool operator==(const ListOffsetsRequest&, const ListOffsetsRequest&) = default;
};

}  // namespace rivet::protocol
