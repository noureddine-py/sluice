#include "security/token.hpp"

#include <span>

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#include "base/try.hpp"

namespace rivet::security {
namespace {

constexpr std::string_view kBase64Url =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

std::string base64url(ByteSpan data) {
    std::string out;
    out.reserve((data.size() * 4 + 2) / 3);
    std::size_t i = 0;
    for (; i + 3 <= data.size(); i += 3) {
        const unsigned v = (std::to_integer<unsigned>(data[i]) << 16U)
                           | (std::to_integer<unsigned>(data[i + 1]) << 8U)
                           | std::to_integer<unsigned>(data[i + 2]);
        out += kBase64Url[(v >> 18U) & 0x3FU];
        out += kBase64Url[(v >> 12U) & 0x3FU];
        out += kBase64Url[(v >> 6U) & 0x3FU];
        out += kBase64Url[v & 0x3FU];
    }
    const std::size_t rest = data.size() - i;
    if (rest > 0) {
        unsigned v = std::to_integer<unsigned>(data[i]) << 16U;
        if (rest == 2) {
            v |= std::to_integer<unsigned>(data[i + 1]) << 8U;
        }
        out += kBase64Url[(v >> 18U) & 0x3FU];
        out += kBase64Url[(v >> 12U) & 0x3FU];
        if (rest == 2) {
            out += kBase64Url[(v >> 6U) & 0x3FU];
        }
    }
    return out;
}

int hex_value(char c) {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }
    return -1;
}

}  // namespace

Result<std::string> generate_token() {
    std::array<unsigned char, kTokenSecretBytes> secret{};
    if (RAND_bytes(secret.data(), static_cast<int>(secret.size())) != 1) {
        return make_error(ErrorCode::internal, "the OpenSSL random generator failed");
    }
    std::string token(kTokenPrefix);
    token += base64url(std::as_bytes(std::span(secret)));
    OPENSSL_cleanse(secret.data(), secret.size());
    return token;
}

Result<Sha256> sha256(ByteSpan data) {
    std::array<unsigned char, EVP_MAX_MD_SIZE> md{};
    unsigned int length = 0;
    if (EVP_Digest(data.data(), data.size(), md.data(), &length, EVP_sha256(), nullptr) != 1
        || length != Sha256{}.size()) {
        return make_error(ErrorCode::internal, "SHA-256 failed");
    }
    Sha256 out{};
    for (std::size_t i = 0; i < out.size(); ++i) {
        out[i] = std::byte{md[i]};
    }
    return out;
}

std::string to_hex(const Sha256& digest) {
    constexpr std::string_view kDigits = "0123456789abcdef";
    std::string out;
    out.reserve(digest.size() * 2);
    for (const std::byte b : digest) {
        out += kDigits[std::to_integer<unsigned>(b) >> 4U];
        out += kDigits[std::to_integer<unsigned>(b) & 0xFU];
    }
    return out;
}

Result<Sha256> sha256_from_hex(std::string_view hex) {
    Sha256 out{};
    if (hex.size() != out.size() * 2) {
        return make_error(ErrorCode::invalid_argument,
                          "a SHA-256 digest is 64 hex digits, got {} characters", hex.size());
    }
    for (std::size_t i = 0; i < out.size(); ++i) {
        const int high = hex_value(hex[2 * i]);
        const int low = hex_value(hex[2 * i + 1]);
        if (high < 0 || low < 0) {
            return make_error(ErrorCode::invalid_argument, "a SHA-256 digest is hex digits only");
        }
        out[i] = static_cast<std::byte>((high << 4) | low);
    }
    return out;
}

bool equal_digests(const Sha256& a, const Sha256& b) noexcept {
    return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

}  // namespace rivet::security
