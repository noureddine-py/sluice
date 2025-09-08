#include "protocol/hello.hpp"

#include <algorithm>
#include <string_view>
#include <utility>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet::protocol {
namespace {

bool is_printable_ascii(std::string_view s) {
    return std::ranges::all_of(s, [](char c) {
        const auto byte = static_cast<unsigned char>(c);
        return byte >= 0x20 && byte <= 0x7E;
    });
}

Status validate_payload_limit(std::uint32_t size, std::string_view peer) {
    if (size < kMinAdvertisedPayloadSize || size > kMaxPayloadSize) {
        return make_error(ErrorCode::protocol_error, "{} max_payload_size {} is outside {}..{}",
                          peer, size, kMinAdvertisedPayloadSize, kMaxPayloadSize);
    }
    return {};
}

Result<HelloRequest> read_hello_request(ByteSpan body) {
    ByteReader reader(body, ErrorCode::protocol_error);
    HelloRequest request;
    RIVET_ASSIGN_OR_RETURN(request.versions.min, reader.u16());
    RIVET_ASSIGN_OR_RETURN(request.versions.max, reader.u16());
    RIVET_ASSIGN_OR_RETURN(request.max_payload_size, reader.u32());
    RIVET_ASSIGN_OR_RETURN(const std::string_view name, reader.string16(kMaxClientNameSize));
    request.client_name = std::string(name);
    RIVET_TRY(reader.expect_end());
    RIVET_TRY(validate_hello_request(request));
    return request;
}

Result<HelloResponse> read_hello_response(ByteSpan body, ProtocolVersionRange offered) {
    ByteReader reader(body, ErrorCode::protocol_error);
    HelloResponse response;
    RIVET_ASSIGN_OR_RETURN(response.version, reader.u16());
    RIVET_ASSIGN_OR_RETURN(response.max_payload_size, reader.u32());
    RIVET_ASSIGN_OR_RETURN(response.max_in_flight_requests, reader.u32());
    RIVET_TRY(reader.expect_end());
    RIVET_TRY(validate_hello_response(response));
    if (response.version < offered.min || response.version > offered.max) {
        return make_error(ErrorCode::protocol_error,
                          "server selected protocol version {} outside the offered range {}..{}",
                          response.version, offered.min, offered.max);
    }
    return response;
}

}  // namespace

Status validate_hello_request(const HelloRequest& request) {
    const ProtocolVersionRange& versions = request.versions;
    if (versions.min == 0 || versions.min > versions.max) {
        return make_error(ErrorCode::protocol_error, "invalid protocol version range {}..{}",
                          versions.min, versions.max);
    }
    RIVET_TRY(validate_payload_limit(request.max_payload_size, "client"));
    if (request.client_name.size() > kMaxClientNameSize) {
        return make_error(ErrorCode::protocol_error, "client_name of {} bytes exceeds {} bytes",
                          request.client_name.size(), kMaxClientNameSize);
    }
    if (!is_printable_ascii(request.client_name)) {
        return make_error(ErrorCode::protocol_error,
                          "client_name contains bytes outside printable ASCII");
    }
    return {};
}

Status validate_hello_response(const HelloResponse& response) {
    if (response.version == 0) {
        return make_error(ErrorCode::protocol_error, "protocol version 0 is invalid");
    }
    RIVET_TRY(validate_payload_limit(response.max_payload_size, "server"));
    if (response.max_in_flight_requests == 0) {
        return make_error(ErrorCode::protocol_error, "max_in_flight_requests must be at least 1");
    }
    return {};
}

void encode_hello_request(const HelloRequest& request, ByteWriter& out) {
    RIVET_DCHECK(validate_hello_request(request).ok(), "encoding an invalid Hello request");
    out.u16(request.versions.min);
    out.u16(request.versions.max);
    out.u32(request.max_payload_size);
    out.string16(request.client_name);
}

Result<HelloRequest> decode_hello_request(ByteSpan body) {
    Result<HelloRequest> request = read_hello_request(body);
    if (!request.ok()) {
        return with_context(std::move(request).error(), "Hello request");
    }
    return request;
}

void encode_hello_response(const HelloResponse& response, ByteWriter& out) {
    RIVET_DCHECK(validate_hello_response(response).ok(), "encoding an invalid Hello response");
    out.u16(response.version);
    out.u32(response.max_payload_size);
    out.u32(response.max_in_flight_requests);
}

Result<HelloResponse> decode_hello_response(ByteSpan body, ProtocolVersionRange offered) {
    Result<HelloResponse> response = read_hello_response(body, offered);
    if (!response.ok()) {
        return with_context(std::move(response).error(), "Hello response");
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
