#include "operations/sha256.hpp"

#include <array>

#include <openssl/evp.h>

#include "base/try.hpp"

namespace rivet::operations {

void Sha256::Free::operator()(evp_md_ctx_st* ctx) const noexcept {
    EVP_MD_CTX_free(ctx);
}

Result<Sha256> Sha256::create() {
    std::unique_ptr<evp_md_ctx_st, Free> ctx(EVP_MD_CTX_new());
    if (!ctx || EVP_DigestInit_ex(ctx.get(), EVP_sha256(), nullptr) != 1) {
        return make_error(ErrorCode::internal, "OpenSSL cannot initialise SHA-256");
    }
    return Sha256(std::move(ctx));
}

Sha256::~Sha256() = default;

Status Sha256::update(ByteSpan data) {
    if (EVP_DigestUpdate(ctx_.get(), data.data(), data.size()) != 1) {
        return make_error(ErrorCode::internal, "SHA-256 update failed");
    }
    return {};
}

Result<std::string> Sha256::finish() {
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(ctx_.get(), digest.data(), &length) != 1 || length != 32) {
        return make_error(ErrorCode::internal, "SHA-256 finalisation failed");
    }
    static constexpr std::string_view kHex = "0123456789abcdef";
    std::string hex;
    hex.reserve(std::size_t{2} * length);
    for (unsigned int i = 0; i < length; ++i) {
        hex.push_back(kHex[digest[i] >> 4U]);
        hex.push_back(kHex[digest[i] & 0x0FU]);
    }
    return hex;
}

Result<std::string> sha256_hex(ByteSpan data) {
    RIVET_ASSIGN_OR_RETURN(Sha256 hasher, Sha256::create());
    RIVET_TRY(hasher.update(data));
    return hasher.finish();
}

}  // namespace rivet::operations
