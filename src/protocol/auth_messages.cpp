#include "protocol/auth_messages.hpp"

#include "base/try.hpp"
#include "protocol/body_codec.hpp"

namespace rivet::protocol {
namespace {

Result<AuthenticateRequest> read_request(ByteReader& in) {
    AuthenticateRequest m;
    RIVET_ASSIGN_OR_RETURN(m.mechanism, body::read_string(in, kMaxMechanismSize));
    RIVET_ASSIGN_OR_RETURN(const ByteSpan credential, in.bytes32(kMaxCredentialSize));
    m.credential.assign(credential.begin(), credential.end());
    return m;
}

Result<AuthenticateResponse> read_response(ByteReader& in) {
    AuthenticateResponse m;
    RIVET_ASSIGN_OR_RETURN(m.principal, body::read_string(in, kMaxPrincipalSize));
    return m;
}

}  // namespace

Status AuthenticateRequest::validate() const {
    RIVET_TRY(body::check_size("mechanism", mechanism.size(), kMaxMechanismSize));
    return body::check_size("credential", credential.size(), kMaxCredentialSize);
}

void AuthenticateRequest::encode(ByteWriter& out) const {
    out.string16(mechanism);
    out.bytes32(credential);
}

Result<AuthenticateRequest> AuthenticateRequest::decode(ByteSpan body) {
    return body::decode_body<AuthenticateRequest>(body, "Authenticate request", read_request);
}

Status AuthenticateResponse::validate() const {
    return body::check_size("principal", principal.size(), kMaxPrincipalSize);
}

void AuthenticateResponse::encode(ByteWriter& out) const {
    out.string16(principal);
}

Result<AuthenticateResponse> AuthenticateResponse::decode(ByteSpan body) {
    return body::decode_body<AuthenticateResponse>(body, "Authenticate response", read_response);
}

}  // namespace rivet::protocol
