#include "server/access_control.hpp"

#include "base/try.hpp"

namespace rivet::server {

const Principal& anonymous_principal() {
    static const Principal anonymous{.name = "anonymous"};
    return anonymous;
}

Result<Principal> NoAuthentication::authenticate(std::string_view /*mechanism*/,
                                                 ByteSpan /*credential*/) const {
    return make_error(ErrorCode::unsupported, "authentication is not enabled on this server");
}

}  // namespace rivet::server
