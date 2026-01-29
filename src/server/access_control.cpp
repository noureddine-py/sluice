#include "server/access_control.hpp"

#include <utility>

#include "base/try.hpp"
#include "security/token.hpp"

namespace rivet::server {

const Principal& anonymous_principal() {
    static const Principal anonymous{.name = "anonymous"};
    return anonymous;
}

Result<Principal> NoAuthentication::authenticate(std::string_view /*mechanism*/,
                                                 ByteSpan /*credential*/) const {
    return make_error(ErrorCode::unsupported, "authentication is not enabled on this server");
}

TokenAuthenticator::TokenAuthenticator(security::CredentialSet credentials, const Clock& clock)
    : clock_(clock),
      credentials_(std::make_shared<const security::CredentialSet>(std::move(credentials))) {}

Result<Principal> TokenAuthenticator::authenticate(std::string_view mechanism,
                                                   ByteSpan credential) const {
    if (mechanism != "token") {
        return make_error(ErrorCode::unsupported,
                          "this server offers only the \"token\" mechanism");
    }
    RIVET_ASSIGN_OR_RETURN(const security::Sha256 digest, security::sha256(credential));
    std::shared_ptr<const security::CredentialSet> credentials;
    {
        const std::scoped_lock lock(mu_);
        credentials = credentials_;
    }
    const security::Credential* match = credentials->find(digest);
    // One message for every rejection, so a client cannot tell an unknown
    // token from a revoked one.
    if (match == nullptr) {
        return make_error(ErrorCode::unauthenticated, "invalid credential");
    }
    if (match->expires_at_ms && clock_.wall_time_ms() >= *match->expires_at_ms) {
        return make_error(ErrorCode::unauthenticated, "credential expired");
    }
    return Principal{.name = match->principal};
}

void TokenAuthenticator::replace(security::CredentialSet credentials) {
    auto fresh = std::make_shared<const security::CredentialSet>(std::move(credentials));
    const std::scoped_lock lock(mu_);
    credentials_ = std::move(fresh);
}

AclAuthorizer::AclAuthorizer(security::AclSet acl)
    : acl_(std::make_shared<const security::AclSet>(std::move(acl))) {}

std::shared_ptr<const security::AclSet> AclAuthorizer::current() const {
    const std::scoped_lock lock(mu_);
    return acl_;
}

bool AclAuthorizer::allows(const Principal& principal, security::ResourceKind kind,
                           std::string_view name, security::Operation operation) const {
    return current()->allows(principal.name, kind, name, operation);
}

bool AclAuthorizer::allows_any(const Principal& principal, security::ResourceKind kind,
                               security::Operation operation) const {
    return current()->grants_any(principal.name, kind, operation);
}

void AclAuthorizer::replace(security::AclSet acl) {
    auto fresh = std::make_shared<const security::AclSet>(std::move(acl));
    const std::scoped_lock lock(mu_);
    acl_ = std::move(fresh);
}

}  // namespace rivet::server
