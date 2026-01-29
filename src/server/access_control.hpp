#pragma once

// The session's seams for authentication and authorization
// (wire-protocol.md sections 3 and 12.1; docs/security/threat-model.md).
//
// The dispatcher decides which (resource, operation) pairs a request needs;
// an Authorizer only answers whether a principal holds one. Implementations
// are called on session strands, concurrently from many sessions, so they
// must be thread-safe and must not block.

#include <memory>
#include <mutex>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "base/clock.hpp"
#include "security/acl.hpp"
#include "security/credentials.hpp"

namespace rivet::server {

struct Principal {
    std::string name;

    friend bool operator==(const Principal&, const Principal&) = default;
};

class Authenticator {
  public:
    Authenticator() = default;
    Authenticator(const Authenticator&) = delete;
    Authenticator& operator=(const Authenticator&) = delete;
    virtual ~Authenticator() = default;

    // Whether a session must authenticate before any request other than
    // Hello and Authenticate. Sessions of a server that does not require it
    // act as anonymous_principal().
    [[nodiscard]] virtual bool required() const noexcept = 0;

    // Fails with unsupported for a mechanism it does not offer and with
    // unauthenticated for a credential it rejects. Must never put the
    // credential in an error or a log line.
    [[nodiscard]] virtual Result<Principal> authenticate(std::string_view mechanism,
                                                         ByteSpan credential) const = 0;
};

class Authorizer {
  public:
    Authorizer() = default;
    Authorizer(const Authorizer&) = delete;
    Authorizer& operator=(const Authorizer&) = delete;
    virtual ~Authorizer() = default;

    // Whether `principal` may perform `operation` on resource `name` of
    // `kind` (empty for the cluster).
    [[nodiscard]] virtual bool allows(const Principal& principal, security::ResourceKind kind,
                                      std::string_view name,
                                      security::Operation operation) const = 0;

    // Whether `principal` holds `operation` on any resource of `kind`.
    [[nodiscard]] virtual bool allows_any(const Principal& principal, security::ResourceKind kind,
                                          security::Operation operation) const = 0;
};

[[nodiscard]] const Principal& anonymous_principal();

// Authentication disabled (development mode): no session needs it, and
// Authenticate fails with unsupported.
class NoAuthentication final : public Authenticator {
  public:
    [[nodiscard]] bool required() const noexcept override { return false; }
    [[nodiscard]] Result<Principal> authenticate(std::string_view mechanism,
                                                 ByteSpan credential) const override;
};

class AllowAll final : public Authorizer {
  public:
    [[nodiscard]] bool allows(const Principal& /*principal*/, security::ResourceKind /*kind*/,
                              std::string_view /*name*/,
                              security::Operation /*operation*/) const override {
        return true;
    }
    [[nodiscard]] bool allows_any(const Principal& /*principal*/, security::ResourceKind /*kind*/,
                                  security::Operation /*operation*/) const override {
        return true;
    }
};

// The "token" mechanism against a credentials file. replace() swaps in a
// reloaded file atomically: an Authenticate sees either the old set or the
// new one, never a mix. Expiry is checked against the clock's wall time.
class TokenAuthenticator final : public Authenticator {
  public:
    TokenAuthenticator(security::CredentialSet credentials, const Clock& clock);

    [[nodiscard]] bool required() const noexcept override { return true; }
    [[nodiscard]] Result<Principal> authenticate(std::string_view mechanism,
                                                 ByteSpan credential) const override;
    void replace(security::CredentialSet credentials);

  private:
    const Clock& clock_;
    mutable std::mutex mu_;  // guards credentials_ (the pointer, not the set)
    std::shared_ptr<const security::CredentialSet> credentials_;
};

// Grants exactly what an ACL file lists; replace() swaps in a reloaded file
// atomically.
class AclAuthorizer final : public Authorizer {
  public:
    explicit AclAuthorizer(security::AclSet acl);

    [[nodiscard]] bool allows(const Principal& principal, security::ResourceKind kind,
                              std::string_view name, security::Operation operation) const override;
    [[nodiscard]] bool allows_any(const Principal& principal, security::ResourceKind kind,
                                  security::Operation operation) const override;
    void replace(security::AclSet acl);

  private:
    [[nodiscard]] std::shared_ptr<const security::AclSet> current() const;

    mutable std::mutex mu_;  // guards acl_ (the pointer, not the set)
    std::shared_ptr<const security::AclSet> acl_;
};

}  // namespace rivet::server
