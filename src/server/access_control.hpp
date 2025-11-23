#pragma once

// The session's seams for authentication and authorization
// (wire-protocol.md sections 3 and 12.1). Release 0.1 ships the open
// implementations below; token authentication and ACLs implement the same
// interfaces. Both are called on session strands, concurrently from many
// sessions, so implementations must be thread-safe and must not block.

#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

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

    // Decides whether `principal` may perform `type` on `resource`: the topic
    // or group the request names, or empty for server-wide requests
    // (ListTopics, ServerStatus). Fails with permission_denied.
    [[nodiscard]] virtual Status authorize(const Principal& principal, protocol::MessageType type,
                                           std::string_view resource) const = 0;
};

[[nodiscard]] const Principal& anonymous_principal();

// Authentication disabled: no session needs it, and Authenticate fails with
// unsupported.
class NoAuthentication final : public Authenticator {
  public:
    [[nodiscard]] bool required() const noexcept override { return false; }
    [[nodiscard]] Result<Principal> authenticate(std::string_view mechanism,
                                                 ByteSpan credential) const override;
};

class AllowAll final : public Authorizer {
  public:
    [[nodiscard]] Status authorize(const Principal& /*principal*/, protocol::MessageType /*type*/,
                                   std::string_view /*resource*/) const override {
        return {};
    }
};

}  // namespace rivet::server
