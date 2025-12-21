#pragma once

// Incremental SHA-256 through OpenSSL's EVP interface, for backup manifests.
// Integrity of copied files, not authentication: the manifest has no key.

#include <memory>
#include <string>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

struct evp_md_ctx_st;

namespace rivet::operations {

class Sha256 {
  public:
    // Fails with internal if OpenSSL cannot provide SHA-256.
    [[nodiscard]] static Result<Sha256> create();

    Sha256(Sha256&&) noexcept = default;
    Sha256& operator=(Sha256&&) noexcept = default;
    ~Sha256();

    [[nodiscard]] Status update(ByteSpan data);
    // Lower-case hex digest. The object must not be used afterwards.
    [[nodiscard]] Result<std::string> finish();

  private:
    struct Free {
        void operator()(evp_md_ctx_st* ctx) const noexcept;
    };
    explicit Sha256(std::unique_ptr<evp_md_ctx_st, Free> ctx) noexcept : ctx_(std::move(ctx)) {}

    std::unique_ptr<evp_md_ctx_st, Free> ctx_;
};

// Digest of a complete buffer, as lower-case hex.
[[nodiscard]] Result<std::string> sha256_hex(ByteSpan data);

}  // namespace rivet::operations
