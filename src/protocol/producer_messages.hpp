#pragma once

// InitProducer (docs/contracts/wire-protocol.md, section 12.3): obtains the
// identity a deduplicating producer stamps on its batches (delivery.md
// section 7). Codec shape: see body_codec.hpp.

#include <cstdint>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

struct InitProducerResponse {
    std::uint64_t producer_id = 0;  // never 0
    std::uint16_t producer_epoch = 0;

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<InitProducerResponse> decode(ByteSpan body);

    friend bool operator==(const InitProducerResponse&, const InitProducerResponse&) = default;
};

// The request has an empty body.
struct InitProducerRequest {
    static constexpr MessageType kType = MessageType::init_producer;
    using Response = InitProducerResponse;

    [[nodiscard]] Status validate() const { return {}; }
    void encode(ByteWriter& /*out*/) const {}
    [[nodiscard]] static Result<InitProducerRequest> decode(ByteSpan body);

    friend bool operator==(const InitProducerRequest&, const InitProducerRequest&) = default;
};

}  // namespace rivet::protocol
