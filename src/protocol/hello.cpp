#include "protocol/hello.hpp"

#include <algorithm>
#include <string_view>

#include "base/try.hpp"
#include "protocol/body_codec.hpp"

namespace rivet::protocol {
namespace {

bool is_printable_ascii(std::string_view s) {
    return std::ranges::all_of(s, [](char c) {
        const auto byte = static_cast<unsigned char>(c);
        return byte >= 0x20 && byte <= 0x7E;
    });
}

Status check_payload_limit(std::uint32_t size, std::string_view peer) {
    if (size < kMinAdvertisedPayloadSize || size > kMaxPayloadSize) {
        return make_error(ErrorCode::invalid_argument, "{} max_payload_size {} is outside {}..{}",
                          peer, size, kMinAdvertisedPayloadSize, kMaxPayloadSize);
    }
    return {};
}

Result<HelloRequest> read_request(ByteReader& in) {
    HelloRequest m;
    RIVET_ASSIGN_OR_RETURN(m.versions.min, in.u16());
    RIVET_ASSIGN_OR_RETURN(m.versions.max, in.u16());
    RIVET_ASSIGN_OR_RETURN(m.max_payload_size, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.client_name, body::read_string(in, kMaxClientNameSize));
    return m;
}

Result<HelloResponse> read_response(ByteReader& in) {
    HelloResponse m;
    RIVET_ASSIGN_OR_RETURN(m.version, in.u16());
    RIVET_ASSIGN_OR_RETURN(m.max_payload_size, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.max_in_flight_requests, in.u32());
    return m;
}

}  // namespace

Status HelloRequest::validate() const {
    if (versions.min == 0 || versions.min > versions.max) {
        return make_error(ErrorCode::invalid_argument, "invalid protocol version range {}..{}",
                          versions.min, versions.max);
    }
    RIVET_TRY(check_payload_limit(max_payload_size, "client"));
    RIVET_TRY(body::check_size("client_name", client_name.size(), kMaxClientNameSize));
    if (!is_printable_ascii(client_name)) {
        return make_error(ErrorCode::invalid_argument,
                          "client_name contains bytes outside printable ASCII");
    }
    return {};
}

void HelloRequest::encode(ByteWriter& out) const {
    out.u16(versions.min);
    out.u16(versions.max);
    out.u32(max_payload_size);
    out.string16(client_name);
}

Result<HelloRequest> HelloRequest::decode(ByteSpan body) {
    return body::decode_body<HelloRequest>(body, "Hello request", read_request);
}

Status HelloResponse::validate() const {
    if (version == 0) {
        return make_error(ErrorCode::invalid_argument, "protocol version 0 is invalid");
    }
    RIVET_TRY(check_payload_limit(max_payload_size, "server"));
    if (max_in_flight_requests == 0) {
        return make_error(ErrorCode::invalid_argument, "max_in_flight_requests must be at least 1");
    }
    return {};
}

void HelloResponse::encode(ByteWriter& out) const {
    out.u16(version);
    out.u32(max_payload_size);
    out.u32(max_in_flight_requests);
}

Result<HelloResponse> HelloResponse::decode(ByteSpan body, ProtocolVersionRange offered) {
    RIVET_ASSIGN_OR_RETURN(HelloResponse response,
                           body::decode_body<HelloResponse>(body, "Hello response", read_response));
    if (response.version < offered.min || response.version > offered.max) {
        return make_error(ErrorCode::protocol_error,
                          "Hello response: server selected protocol version {} outside the "
                          "offered range {}..{}",
                          response.version, offered.min, offered.max);
    }
    return response;
}

Result<std::uint16_t> negotiate_protocol_version(ProtocolVersionRange offered,
                                                 ProtocolVersionRange supported) {
    const std::uint16_t low = std::max(offered.min, supported.min);
    const std::uint16_t high = std::min(offered.max, supported.max);
    if (low > high) {
        return make_error(ErrorCode::unsupported_version,
                          "no common protocol version: offered {}..{}, supported {}..{}",
                          offered.min, offered.max, supported.min, supported.max);
    }
    return high;
}

}  // namespace rivet::protocol
