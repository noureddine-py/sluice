#pragma once

// The Hello exchange (docs/contracts/wire-protocol.md, section 8): the first
// request on every connection. It selects the protocol version and tells each
// peer the largest payload the other accepts. The codec shape is the one
// described in body_codec.hpp.

#include <cstddef>
#include <cstdint>
#include <string>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

// An inclusive range of protocol versions. The protocol version covers message
// types, flags and bodies; kFrameVersion covers only the header and envelope.
struct ProtocolVersionRange {
    std::uint16_t min = 0;
    std::uint16_t max = 0;

    friend bool operator==(const ProtocolVersionRange&, const ProtocolVersionRange&) = default;
};

inline constexpr ProtocolVersionRange kSupportedProtocolVersions{.min = 1, .max = 1};

// A peer may not advertise less than it already had to accept during the
// handshake.
inline constexpr std::uint32_t kMinAdvertisedPayloadSize = kHandshakePayloadLimit;

inline constexpr std::size_t kMaxClientNameSize = 64;

struct HelloResponse {
    std::uint16_t version = 0;           // the selected protocol version
    std::uint32_t max_payload_size = 0;  // largest request payload the server accepts
    std::uint32_t max_in_flight_requests = 0;

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    // Also fails if the server selected a version outside `offered`, the range
    // the client sent; that check cannot be forgotten by the caller.
    [[nodiscard]] static Result<HelloResponse> decode(ByteSpan body, ProtocolVersionRange offered);

    friend bool operator==(const HelloResponse&, const HelloResponse&) = default;
};

struct HelloRequest {
    static constexpr MessageType kType = MessageType::hello;
    using Response = HelloResponse;

    ProtocolVersionRange versions = kSupportedProtocolVersions;
    std::uint32_t max_payload_size = 0;  // largest response payload the client accepts
    std::string client_name{};           // printable ASCII; the server logs it verbatim

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<HelloRequest> decode(ByteSpan body);

    friend bool operator==(const HelloRequest&, const HelloRequest&) = default;
};

// The highest version in both ranges. Fails with unsupported_version, naming
// both ranges, when they do not overlap.
[[nodiscard]] Result<std::uint16_t> negotiate_protocol_version(
    ProtocolVersionRange offered, ProtocolVersionRange supported = kSupportedProtocolVersions);

}  // namespace rivet::protocol
