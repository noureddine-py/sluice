#pragma once

// The frame layer of the wire protocol (docs/contracts/wire-protocol.md,
// sections 4 and 5): layout constants, the header value types and their
// validating codec. Stream reassembly is in frame_decoder.hpp.

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

namespace rivet::protocol {

// "RIVT". A byte string rather than an integer, so byte order never applies.
inline constexpr std::array<std::byte, 4> kFrameMagic{std::byte{0x52}, std::byte{0x49},
                                                      std::byte{0x56}, std::byte{0x54}};

// Covers the header layout and the response envelope. Not negotiated; the
// protocol version negotiated in Hello covers everything else.
inline constexpr std::uint16_t kFrameVersion = 1;

inline constexpr std::size_t kFrameHeaderSize = 24;

// No frame payload may exceed this, whatever limit a peer advertises.
inline constexpr std::uint32_t kMaxPayloadSize = 64U * 1024U * 1024U;

// The payload limit both peers enforce until the Hello exchange completes.
inline constexpr std::uint32_t kHandshakePayloadLimit = 64U * 1024U;

// Values are frozen (contract section 10). A MessageType may hold a value that
// is not listed: the frame layer passes unknown types through so that the
// dispatcher can answer them with `unsupported`.
enum class MessageType : std::uint16_t {
    hello = 1,
    authenticate = 2,
    goodbye = 3,

    create_topic = 10,
    delete_topic = 11,
    describe_topic = 12,
    list_topics = 13,
    alter_topic_config = 14,
    create_partitions = 15,

    publish = 20,
    fetch = 21,
    list_offsets = 22,
    init_producer = 23,

    join_group = 30,
    heartbeat = 31,
    commit_offsets = 32,
    fetch_committed_offsets = 33,
    leave_group = 34,
    describe_group = 35,

    server_status = 40,
};

// Stable lower-case name, e.g. "commit_offsets"; "unknown" for unlisted values.
[[nodiscard]] std::string_view to_string(MessageType type) noexcept;

// The header's flag bits. Only the bits named here exist; decoding rejects a
// header carrying any other bit, so a FrameFlags value is always valid.
struct FrameFlags {
    static constexpr std::uint32_t kResponseBit = 1U << 0;
    static constexpr std::uint32_t kKnownBits = kResponseBit;

    // Set on every frame the server sends, clear on every frame a client sends.
    bool response = false;

    [[nodiscard]] constexpr std::uint32_t to_wire() const noexcept {
        return response ? kResponseBit : 0U;
    }

    friend constexpr bool operator==(FrameFlags, FrameFlags) noexcept = default;
};

// A header this build can read. Magic and version are implied.
struct FrameHeader {
    MessageType type{};
    FrameFlags flags{};
    std::uint32_t payload_size = 0;
    std::uint64_t correlation_id = 0;

    friend bool operator==(const FrameHeader&, const FrameHeader&) = default;
};

// Appends the 24-byte encoding of `header`. Fails with resource_exhausted,
// writing nothing, if header.payload_size exceeds kMaxPayloadSize.
[[nodiscard]] Status encode_frame_header(const FrameHeader& header, ByteWriter& out);

// Returns header followed by payload. Fails with resource_exhausted if the
// payload exceeds kMaxPayloadSize. Callers must also respect the limit their
// peer advertised; this checks only the hard maximum.
[[nodiscard]] Result<Bytes> encode_frame(MessageType type, FrameFlags flags,
                                         std::uint64_t correlation_id, ByteSpan payload);

// Checks the leading bytes of a header that may not have fully arrived yet:
// fails as soon as the magic bytes or the version received so far are wrong
// (protocol_error and unsupported_version respectively). Lets a receiver refuse
// a peer that speaks another protocol without waiting for a full header.
[[nodiscard]] Status validate_frame_header_prefix(ByteSpan prefix);

// Validates and decodes a complete header in contract order: magic
// (protocol_error), version (unsupported_version), reserved flag bits
// (protocol_error), declared payload size (resource_exhausted). The size limit
// is the smaller of `max_payload_size` and kMaxPayloadSize.
[[nodiscard]] Result<FrameHeader> decode_frame_header(
    std::span<const std::byte, kFrameHeaderSize> bytes, std::uint32_t max_payload_size);

}  // namespace rivet::protocol
