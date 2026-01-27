#pragma once

// Bearer tokens for the "token" authentication mechanism
// (docs/security/threat-model.md, "Credentials").
//
// A token is 32 bytes from the OpenSSL CSPRNG, shown to the operator once and
// never stored. The server keeps only its SHA-256 digest and compares
// digests in constant time, so neither a stolen credentials file nor timing
// reveals a usable token.

#include <array>
#include <cstddef>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

namespace rivet::security {

inline constexpr std::size_t kTokenSecretBytes = 32;
// Marks a string as a Rivet token, so that secret scanners and people can
// recognise one that leaked.
inline constexpr std::string_view kTokenPrefix = "rvt_";

using Sha256 = std::array<std::byte, 32>;

// A new token: kTokenPrefix followed by the base64url encoding (no padding)
// of kTokenSecretBytes random bytes. internal if the CSPRNG fails.
[[nodiscard]] Result<std::string> generate_token();

[[nodiscard]] Result<Sha256> sha256(ByteSpan data);

// Lower-case hex, 64 characters.
[[nodiscard]] std::string to_hex(const Sha256& digest);
// invalid_argument unless `hex` is exactly 64 hex digits.
[[nodiscard]] Result<Sha256> sha256_from_hex(std::string_view hex);

// Takes the same time whichever bytes differ (CRYPTO_memcmp).
[[nodiscard]] bool equal_digests(const Sha256& a, const Sha256& b) noexcept;

}  // namespace rivet::security
