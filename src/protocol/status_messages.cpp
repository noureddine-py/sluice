#include "protocol/status_messages.hpp"

#include "base/try.hpp"
#include "protocol/body_codec.hpp"

namespace rivet::protocol {
namespace {

Result<std::string> read_reason(ByteReader& in) {
    return body::read_string(in, kMaxNotReadyReasonSize);
}

Result<ServerStatusResponse> read_response(ByteReader& in) {
    ServerStatusResponse m;
    RIVET_ASSIGN_OR_RETURN(m.server_version, body::read_string(in, kMaxServerVersionSize));
    RIVET_ASSIGN_OR_RETURN(m.incarnation, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.uptime_ms, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.ready, in.boolean());
    RIVET_ASSIGN_OR_RETURN(
        m.not_ready_reasons,
        body::read_list<std::string>(in, kMaxNotReadyReasons, body::kMinStringSize, read_reason));
    return m;
}

}  // namespace

Status ServerStatusResponse::validate() const {
    RIVET_TRY(body::check_size("server_version", server_version.size(), kMaxServerVersionSize));
    RIVET_TRY(
        body::check_count("not_ready_reasons", not_ready_reasons.size(), kMaxNotReadyReasons));
    for (const std::string& reason : not_ready_reasons) {
        RIVET_TRY(body::check_size("not-ready reason", reason.size(), kMaxNotReadyReasonSize));
    }
    if (ready && !not_ready_reasons.empty()) {
        return make_error(ErrorCode::invalid_argument, "a ready server lists not-ready reasons");
    }
    if (!ready && not_ready_reasons.empty()) {
        return make_error(ErrorCode::invalid_argument,
                          "a server that is not ready gives no reason");
    }
    return {};
}

void ServerStatusResponse::encode(ByteWriter& out) const {
    out.string16(server_version);
    out.u64(incarnation);
    out.u64(uptime_ms);
    out.boolean(ready);
    body::write_list(out, not_ready_reasons,
                     [](ByteWriter& o, const std::string& reason) { o.string16(reason); });
}

Result<ServerStatusResponse> ServerStatusResponse::decode(ByteSpan body) {
    return body::decode_body<ServerStatusResponse>(body, "ServerStatus response", read_response);
}

Result<ServerStatusRequest> ServerStatusRequest::decode(ByteSpan body) {
    return body::decode_body<ServerStatusRequest>(
        body, "ServerStatus request",
        [](ByteReader&) -> Result<ServerStatusRequest> { return ServerStatusRequest{}; });
}

}  // namespace rivet::protocol
