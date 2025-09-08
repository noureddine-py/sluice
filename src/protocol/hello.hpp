#pragma once

// The Hello exchange (docs/contracts/wire-protocol.md, section 8): the first
// request on every connection. It selects the protocol version and tells each
// peer the largest payload the other accepts.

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

struct HelloRequest {
    ProtocolVersionRange versions = kSupportedProtocolVersions;
    std::uint32_t max_payload_size = 0;  // largest response payload the client accepts
    std::string client_name{};           // printable ASCII; the server logs it verbatim

    friend bool operator==(const HelloRequest&, const HelloRequest&) = default;
};

struct HelloResponse {
    std::uint16_t version = 0;           // the selected protocol version
    std::uint32_t max_payload_size = 0;  // largest request payload the server accepts
    std::uint32_t max_in_flight_requests = 0;

    friend bool operator==(const HelloResponse&, const HelloResponse&) = default;
};

// Report the first contract rule the message breaks, as protocol_error.
[[nodiscard]] Status validate_hello_request(const HelloRequest& request);
[[nodiscard]] Status validate_hello_response(const HelloResponse& response);

// Appends the request body. Precondition: validate_hello_request() succeeds.
void encode_hello_request(const HelloRequest& request, ByteWriter& out);

// Decodes and validates a request body; every failure is protocol_error.
[[nodiscard]] Result<HelloRequest> decode_hello_request(ByteSpan body);

// Appends the response body, which follows an ok envelope. Precondition:
// validate_hello_response() succeeds.
void encode_hello_response(const HelloResponse& response, ByteWriter& out);

// Decodes and validates a response body; every failure is protocol_error,
// including a selected version outside `offered`, the range the client sent.
[[nodiscard]] Result<HelloResponse> decode_hello_response(ByteSpan body,
                                                          ProtocolVersionRange offered);

// The highest version in both ranges. Fails with unsupported_version, naming
// both ranges, when they do not overlap.
[[nodiscard]] Result<std::uint16_t> negotiate_protocol_version(
    ProtocolVersionRange offered, ProtocolVersionRange supported = kSupportedProtocolVersions);

}  // namespace rivet::protocol
