#pragma once

// Authenticate (docs/contracts/wire-protocol.md, section 12.1). Codec shape:
// see body_codec.hpp.

#include <cstddef>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

inline constexpr std::string_view kTokenMechanism = "token";
inline constexpr std::size_t kMaxMechanismSize = 32;
inline constexpr std::size_t kMaxCredentialSize = 1024;
inline constexpr std::size_t kMaxPrincipalSize = 256;

struct AuthenticateResponse {
    std::string principal{};  // the identity the credential authenticated

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<AuthenticateResponse> decode(ByteSpan body);

    friend bool operator==(const AuthenticateResponse&, const AuthenticateResponse&) = default;
};

struct AuthenticateRequest {
    static constexpr MessageType kType = MessageType::authenticate;
    using Response = AuthenticateResponse;

    std::string mechanism{};  // kTokenMechanism is the only one in release 0.1
    // Secret: never log it or put it in an error. Validation and decoding
    // report only its size.
    Bytes credential{};

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<AuthenticateRequest> decode(ByteSpan body);

    friend bool operator==(const AuthenticateRequest&, const AuthenticateRequest&) = default;
};

}  // namespace rivet::protocol
