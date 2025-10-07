#include "protocol/hello.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"
#include "protocol/envelope.hpp"
#include "protocol/frame.hpp"
#include "protocol/frame_decoder.hpp"

namespace rivet::protocol {
namespace {

using test::concat;
using test::hex;
using test::make_frame;

constexpr std::uint32_t k16MiB = 16U * 1024U * 1024U;

HelloRequest valid_request() {
    return {.versions = {.min = 1, .max = 1}, .max_payload_size = k16MiB, .client_name = "example"};
}

HelloResponse valid_response() {
    return {.version = 1, .max_payload_size = k16MiB, .max_in_flight_requests = 64};
}

// Validation is not applied, so tests can encode bodies the contract forbids.
Bytes raw_request_body(std::uint16_t min, std::uint16_t max, std::uint32_t max_payload,
                       std::string_view name) {
    Bytes out;
    ByteWriter w(out);
    w.u16(min);
    w.u16(max);
    w.u32(max_payload);
    w.string16(name);
    return out;
}

Bytes raw_response_body(std::uint16_t version, std::uint32_t max_payload, std::uint32_t in_flight) {
    Bytes out;
    ByteWriter w(out);
    w.u16(version);
    w.u32(max_payload);
    w.u32(in_flight);
    return out;
}

Bytes request_body(const HelloRequest& request) {
    Bytes out;
    ByteWriter w(out);
    request.encode(w);
    return out;
}

Bytes ok_response_payload(const HelloResponse& response) {
    Bytes out;
    ByteWriter w(out);
    encode_ok_envelope(w);
    response.encode(w);
    return out;
}

TEST(Hello, RequestFrameMatchesTheDocumentedBytes) {
    // docs/contracts/wire-protocol.md section 4.3.
    const Bytes frame = make_frame(MessageType::hello, 1, request_body(valid_request()));
    EXPECT_EQ(frame, hex({0x52, 0x49, 0x56, 0x54, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
                          0x00, 0x11, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
                          0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x07,
                          0x00, 0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65}));
}

TEST(Hello, ResponseFrameMatchesTheDocumentedBytes) {
    const Bytes frame = make_frame(MessageType::hello, 1, ok_response_payload(valid_response()),
                                   {.response = true});
    EXPECT_EQ(frame,
              hex({0x52, 0x49, 0x56, 0x54, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x0e,
                   0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                   0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x40, 0x00, 0x00, 0x00}));
}

TEST(Hello, RequestRoundTripsAtTheBoundsOfEveryField) {
    const std::vector<HelloRequest> requests{
        valid_request(),
        {.versions = {.min = 1, .max = 0xFFFF}, .max_payload_size = kMinAdvertisedPayloadSize},
        {.versions = {.min = 7, .max = 7},
         .max_payload_size = kMaxPayloadSize,
         .client_name = std::string(kMaxClientNameSize, '~')},
        {.versions = {.min = 2, .max = 3},
         .max_payload_size = k16MiB,
         .client_name = " rivet-cpp/0.1.0 (linux) "},
    };
    for (const HelloRequest& request : requests) {
        ASSERT_TRUE(request.validate().ok()) << request.client_name;
        const Result<HelloRequest> decoded = HelloRequest::decode(request_body(request));
        ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
        EXPECT_EQ(*decoded, request);
    }
}

TEST(Hello, RequestRulesAreEnforcedOnBothSides) {
    const auto with = [](auto mutate) {
        HelloRequest request = valid_request();
        mutate(request);
        return request;
    };
    const std::vector<HelloRequest> invalid{
        with([](HelloRequest& r) { r.versions = {.min = 0, .max = 1}; }),
        with([](HelloRequest& r) { r.versions = {.min = 3, .max = 2}; }),
        with([](HelloRequest& r) { r.max_payload_size = kMinAdvertisedPayloadSize - 1; }),
        with([](HelloRequest& r) { r.max_payload_size = kMaxPayloadSize + 1; }),
        with([](HelloRequest& r) { r.max_payload_size = 0; }),
        with([](HelloRequest& r) { r.client_name = std::string(kMaxClientNameSize + 1, 'a'); }),
        with([](HelloRequest& r) { r.client_name = "line\nbreak"; }),
        with([](HelloRequest& r) { r.client_name = "del\x7F"; }),
        with([](HelloRequest& r) { r.client_name = "caf\xC3\xA9"; }),
        with([](HelloRequest& r) { r.client_name = std::string("nul\0", 4); }),
    };
    for (const HelloRequest& request : invalid) {
        // The sender is told it passed a bad argument; a receiver of the same
        // bytes sees a malformed body.
        EXPECT_EQ(request.validate().code(), ErrorCode::invalid_argument) << request.client_name;
        EXPECT_EQ(HelloRequest::decode(request_body(request)).code(), ErrorCode::protocol_error)
            << request.client_name;
    }
}

TEST(Hello, DecodeRequestAppliesValidation) {
    EXPECT_EQ(HelloRequest::decode(raw_request_body(3, 2, k16MiB, "x")).code(),
              ErrorCode::protocol_error);
    EXPECT_EQ(HelloRequest::decode(raw_request_body(1, 1, 1024, "x")).code(),
              ErrorCode::protocol_error);
    EXPECT_EQ(HelloRequest::decode(raw_request_body(1, 1, k16MiB, "tab\t")).code(),
              ErrorCode::protocol_error);
}

TEST(Hello, DecodeRequestRejectsMalformedBodies) {
    const Bytes body = request_body(valid_request());
    for (std::size_t size = 0; size < body.size(); ++size) {
        const Result<HelloRequest> decoded = HelloRequest::decode(ByteSpan(body).first(size));
        ASSERT_FALSE(decoded.ok()) << size;
        EXPECT_EQ(decoded.code(), ErrorCode::protocol_error) << size;
    }

    const Bytes trailing = concat({body, hex({0x00})});
    const Result<HelloRequest> with_trailing = HelloRequest::decode(trailing);
    EXPECT_EQ(with_trailing.code(), ErrorCode::protocol_error);
    EXPECT_NE(with_trailing.error().message().find("Hello request"), std::string::npos);

    // A name length prefix above the limit is refused before the name is read.
    const Bytes long_name =
        raw_request_body(1, 1, k16MiB, std::string(kMaxClientNameSize + 1, 'a'));
    EXPECT_EQ(HelloRequest::decode(long_name).code(), ErrorCode::protocol_error);
}

TEST(Hello, NegotiationPicksTheHighestCommonVersion) {
    using R = ProtocolVersionRange;
    EXPECT_EQ(negotiate_protocol_version(R{1, 1}, R{1, 1}).value(), 1);
    EXPECT_EQ(negotiate_protocol_version(R{1, 3}, R{2, 5}).value(), 3);
    EXPECT_EQ(negotiate_protocol_version(R{4, 9}, R{2, 5}).value(), 5);
    EXPECT_EQ(negotiate_protocol_version(R{2, 3}, R{3, 9}).value(), 3);
    EXPECT_EQ(negotiate_protocol_version(R{1, 0xFFFF}).value(), kSupportedProtocolVersions.max);
}

TEST(Hello, NegotiationFailsWithUnsupportedVersionWhenRangesAreDisjoint) {
    using R = ProtocolVersionRange;
    for (const auto& [offered, supported] :
         {std::pair{R{3, 4}, R{1, 2}}, std::pair{R{1, 2}, R{3, 4}}}) {
        const Result<std::uint16_t> version = negotiate_protocol_version(offered, supported);
        ASSERT_FALSE(version.ok());
        EXPECT_EQ(version.code(), ErrorCode::unsupported_version);
    }
    const Result<std::uint16_t> version = negotiate_protocol_version(R{2, 3}, R{1, 1});
    EXPECT_EQ(version.error().message(),
              "no common protocol version: offered 2..3, supported 1..1");
}

TEST(Hello, ResponseRoundTrips) {
    for (const HelloResponse& response :
         {valid_response(),
          HelloResponse{.version = 0xFFFF,
                        .max_payload_size = kMaxPayloadSize,
                        .max_in_flight_requests = 0xFFFFFFFF},
          HelloResponse{.version = 1,
                        .max_payload_size = kMinAdvertisedPayloadSize,
                        .max_in_flight_requests = 1}}) {
        const Bytes payload = ok_response_payload(response);
        const Result<ResponseEnvelope> envelope = decode_response_envelope(payload);
        ASSERT_TRUE(envelope.ok());
        const Result<HelloResponse> decoded =
            HelloResponse::decode(envelope->body, {.min = 1, .max = 0xFFFF});
        ASSERT_TRUE(decoded.ok()) << decoded.error().to_string();
        EXPECT_EQ(*decoded, response);
    }
}

TEST(Hello, ResponseRulesAreEnforcedOnBothSides) {
    EXPECT_EQ((HelloResponse{.version = 0, .max_payload_size = k16MiB, .max_in_flight_requests = 1})
                  .validate()
                  .code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ((HelloResponse{.version = 1, .max_payload_size = k16MiB, .max_in_flight_requests = 0})
                  .validate()
                  .code(),
              ErrorCode::invalid_argument);

    const ProtocolVersionRange offered{.min = 1, .max = 1};
    for (const Bytes& body :
         {raw_response_body(0, k16MiB, 64), raw_response_body(1, kMinAdvertisedPayloadSize - 1, 64),
          raw_response_body(1, kMaxPayloadSize + 1, 64), raw_response_body(1, k16MiB, 0)}) {
        EXPECT_EQ(HelloResponse::decode(body, offered).code(), ErrorCode::protocol_error);
    }
}

TEST(Hello, ClientRejectsAVersionItDidNotOffer) {
    const Result<HelloResponse> decoded =
        HelloResponse::decode(raw_response_body(2, k16MiB, 64), {.min = 1, .max = 1});
    ASSERT_FALSE(decoded.ok());
    EXPECT_EQ(decoded.code(), ErrorCode::protocol_error);
    EXPECT_NE(decoded.error().message().find("outside the offered range 1..1"), std::string::npos);
}

TEST(Hello, DecodeResponseRejectsMalformedBodies) {
    const Bytes body = raw_response_body(1, k16MiB, 64);
    const ProtocolVersionRange offered{.min = 1, .max = 1};
    for (std::size_t size = 0; size < body.size(); ++size) {
        EXPECT_EQ(HelloResponse::decode(ByteSpan(body).first(size), offered).code(),
                  ErrorCode::protocol_error)
            << size;
    }
    EXPECT_EQ(HelloResponse::decode(concat({body, hex({0x00})}), offered).code(),
              ErrorCode::protocol_error);
}

// Drives one Hello exchange through the real encoders and decoders on both
// sides, the way the session layer will.
struct HelloExchange {
    Result<HelloResponse> client_outcome = Error(ErrorCode::internal, "not run");
    FrameDecoder server_decoder;
    FrameDecoder client_decoder;
};

std::optional<Frame> decode_one(FrameDecoder& decoder, ByteSpan stream) {
    Result<std::optional<Frame>> frame = decoder.next(stream);
    EXPECT_TRUE(frame.ok());
    EXPECT_TRUE(stream.empty());
    return frame.ok() ? std::move(frame).value() : std::nullopt;
}

void run_hello(HelloExchange& exchange, const HelloRequest& request,
               ProtocolVersionRange server_versions, std::uint32_t server_payload_limit) {
    // Client -> server.
    const Bytes request_frame = make_frame(MessageType::hello, 1, request_body(request));
    const std::optional<Frame> received = decode_one(exchange.server_decoder, request_frame);
    ASSERT_TRUE(received);
    ASSERT_EQ(received->header.type, MessageType::hello);
    ASSERT_FALSE(received->header.flags.response);

    Bytes response_payload;
    ByteWriter w(response_payload);
    const Result<HelloRequest> hello = HelloRequest::decode(received->payload);
    ASSERT_TRUE(hello.ok());
    const Result<std::uint16_t> version =
        negotiate_protocol_version(hello->versions, server_versions);
    if (version.ok()) {
        encode_ok_envelope(w);
        const HelloResponse response{.version = *version,
                                     .max_payload_size = server_payload_limit,
                                     .max_in_flight_requests = 64};
        response.encode(w);
        exchange.server_decoder.set_max_payload_size(server_payload_limit);
    } else {
        encode_error_envelope(version.error(), w);
    }

    // Server -> client.
    const Bytes response_frame = make_frame(MessageType::hello, received->header.correlation_id,
                                            response_payload, {.response = true});
    const std::optional<Frame> reply = decode_one(exchange.client_decoder, response_frame);
    ASSERT_TRUE(reply);
    ASSERT_TRUE(reply->header.flags.response);
    ASSERT_EQ(reply->header.correlation_id, 1U);

    const Result<ResponseEnvelope> envelope = decode_response_envelope(reply->payload);
    ASSERT_TRUE(envelope.ok());
    if (!envelope->status.ok()) {
        exchange.client_outcome = envelope->status.error();
        return;
    }
    exchange.client_outcome = HelloResponse::decode(envelope->body, request.versions);
    if (exchange.client_outcome.ok()) {
        exchange.client_decoder.set_max_payload_size(request.max_payload_size);
    }
}

TEST(Hello, ExchangeNegotiatesVersionAndRaisesBothPayloadLimits) {
    HelloExchange exchange;
    HelloRequest request = valid_request();
    request.versions = {.min = 1, .max = 4};
    run_hello(exchange, request, {.min = 1, .max = 3}, 8U * 1024U * 1024U);

    ASSERT_TRUE(exchange.client_outcome.ok()) << exchange.client_outcome.error().to_string();
    EXPECT_EQ(exchange.client_outcome->version, 3);
    EXPECT_EQ(exchange.client_outcome->max_payload_size, 8U * 1024U * 1024U);
    EXPECT_EQ(exchange.server_decoder.max_payload_size(), 8U * 1024U * 1024U);
    EXPECT_EQ(exchange.client_decoder.max_payload_size(), k16MiB);
}

TEST(Hello, ExchangeReportsUnsupportedVersionToTheClient) {
    HelloExchange exchange;
    HelloRequest request = valid_request();
    request.versions = {.min = 5, .max = 6};
    run_hello(exchange, request, kSupportedProtocolVersions, k16MiB);

    EXPECT_EQ(exchange.client_outcome.code(), ErrorCode::unsupported_version);
    EXPECT_EQ(exchange.server_decoder.max_payload_size(), kHandshakePayloadLimit);
    EXPECT_EQ(exchange.client_decoder.max_payload_size(), kHandshakePayloadLimit);
}

}  // namespace
}  // namespace rivet::protocol
