#include "protocol/producer_messages.hpp"

#include "base/try.hpp"
#include "protocol/body_codec.hpp"

namespace rivet::protocol {
namespace {

Result<InitProducerResponse> read_response(ByteReader& in) {
    InitProducerResponse m;
    RIVET_ASSIGN_OR_RETURN(m.producer_id, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.producer_epoch, in.u16());
    return m;
}

}  // namespace

Status InitProducerResponse::validate() const {
    if (producer_id == 0) {
        return make_error(ErrorCode::invalid_argument, "producer id 0 is never issued");
    }
    return {};
}

void InitProducerResponse::encode(ByteWriter& out) const {
    out.u64(producer_id);
    out.u16(producer_epoch);
}

Result<InitProducerResponse> InitProducerResponse::decode(ByteSpan body) {
    return body::decode_body<InitProducerResponse>(body, "InitProducer response", read_response);
}

Result<InitProducerRequest> InitProducerRequest::decode(ByteSpan body) {
    return body::decode_body<InitProducerRequest>(
        body, "InitProducer request",
        [](ByteReader&) -> Result<InitProducerRequest> { return InitProducerRequest{}; });
}

}  // namespace rivet::protocol
