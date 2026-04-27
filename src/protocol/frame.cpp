#include "protocol/frame.hpp"

#include <algorithm>
#include <format>
#include <optional>
#include <string>

#include "base/checked.hpp"
#include "base/try.hpp"

namespace rivet::protocol {
namespace {

constexpr std::size_t kVersionOffset = kFrameMagic.size();
constexpr std::size_t kVersionEnd = kVersionOffset + sizeof(std::uint16_t);

Error payload_too_large(std::size_t size) {
    return make_error(ErrorCode::resource_exhausted,
                      "frame payload of {} bytes exceeds the maximum of {} bytes", size,
                      kMaxPayloadSize);
}

// Untrusted bytes rendered for a diagnostic, e.g. "47 45 54 20".
std::string hex_bytes(ByteSpan bytes) {
    std::string out;
    for (const std::byte b : bytes) {
        if (!out.empty()) {
            out += ' ';
        }
        out += std::format("{:02x}", std::to_integer<unsigned>(b));
    }
    return out;
}

}  // namespace

std::string_view to_string(MessageType type) noexcept {
    switch (type) {
        case MessageType::hello:
            return "hello";
        case MessageType::authenticate:
            return "authenticate";
        case MessageType::goodbye:
            return "goodbye";
        case MessageType::create_topic:
            return "create_topic";
        case MessageType::delete_topic:
            return "delete_topic";
        case MessageType::describe_topic:
            return "describe_topic";
        case MessageType::list_topics:
            return "list_topics";
        case MessageType::alter_topic_config:
            return "alter_topic_config";
        case MessageType::create_partitions:
            return "create_partitions";
        case MessageType::publish:
            return "publish";
        case MessageType::fetch:
            return "fetch";
        case MessageType::list_offsets:
            return "list_offsets";
        case MessageType::init_producer:
            return "init_producer";
        case MessageType::join_group:
            return "join_group";
        case MessageType::heartbeat:
            return "heartbeat";
        case MessageType::commit_offsets:
            return "commit_offsets";
        case MessageType::fetch_committed_offsets:
            return "fetch_committed_offsets";
        case MessageType::leave_group:
            return "leave_group";
        case MessageType::describe_group:
            return "describe_group";
        case MessageType::server_status:
            return "server_status";
    }
    return "unknown";
}

Status encode_frame_header(const FrameHeader& header, ByteWriter& out) {
    if (header.payload_size > kMaxPayloadSize) {
        return payload_too_large(header.payload_size);
    }
    out.bytes(kFrameMagic);
    out.u16(kFrameVersion);
    out.u16(static_cast<std::uint16_t>(header.type));
    out.u32(header.flags.to_wire());
    out.u32(header.payload_size);
    out.u64(header.correlation_id);
    return {};
}

Result<Bytes> encode_frame(MessageType type, FrameFlags flags, std::uint64_t correlation_id,
                           ByteSpan payload) {
    const std::optional<std::uint32_t> payload_size = checked_cast<std::uint32_t>(payload.size());
    if (!payload_size || *payload_size > kMaxPayloadSize) {
        return payload_too_large(payload.size());
    }
    Bytes frame;
    frame.reserve(kFrameHeaderSize + payload.size());
    ByteWriter out(frame);
    RIVET_TRY(encode_frame_header({.type = type,
                                   .flags = flags,
                                   .payload_size = *payload_size,
                                   .correlation_id = correlation_id},
                                  out));
    out.bytes(payload);
    return frame;
}

Status validate_frame_header_prefix(ByteSpan prefix) {
    const ByteSpan magic = prefix.first(std::min(prefix.size(), kFrameMagic.size()));
    if (!std::ranges::equal(magic, ByteSpan(kFrameMagic).first(magic.size()))) {
        return make_error(ErrorCode::protocol_error,
                          "bad frame magic: expected 52 49 56 54 (\"RIVT\"), got {}",
                          hex_bytes(magic));
    }
    if (prefix.size() < kVersionEnd) {
        return {};
    }
    ByteReader reader(prefix.subspan(kVersionOffset), ErrorCode::protocol_error);
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, reader.u16());
    if (version != kFrameVersion) {
        return make_error(ErrorCode::unsupported_version,
                          "unsupported frame version {}; this build implements version {}", version,
                          kFrameVersion);
    }
    return {};
}

Result<FrameHeader> decode_frame_header(std::span<const std::byte, kFrameHeaderSize> bytes,
                                        std::uint32_t max_payload_size) {
    RIVET_TRY(validate_frame_header_prefix(bytes));

    ByteReader reader(bytes, ErrorCode::protocol_error);
    RIVET_TRY(reader.skip(kVersionEnd));
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t type, reader.u16());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t flag_bits, reader.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t payload_size, reader.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t correlation_id, reader.u64());

    const std::uint32_t reserved_bits = flag_bits & ~FrameFlags::kKnownBits;
    if (reserved_bits != 0) {
        return make_error(ErrorCode::protocol_error, "reserved frame flag bits set: 0x{:08x}",
                          reserved_bits);
    }
    const std::uint32_t limit = std::min(max_payload_size, kMaxPayloadSize);
    if (payload_size > limit) {
        return make_error(ErrorCode::resource_exhausted,
                          "declared frame payload of {} bytes exceeds the limit of {} bytes",
                          payload_size, limit);
    }
    return FrameHeader{.type = static_cast<MessageType>(type),
                       .flags = {.response = (flag_bits & FrameFlags::kResponseBit) != 0},
                       .payload_size = payload_size,
                       .correlation_id = correlation_id};
}

}  // namespace rivet::protocol
