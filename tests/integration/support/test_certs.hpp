#pragma once

// Certificates generated at test time with OpenSSL, so no private key is ever
// checked in. Keys are P-256 and live in the test's scratch directory.

#include <filesystem>
#include <string>

namespace rivet::test {

struct TestPki {
    std::filesystem::path ca_certificate;      // PEM, self-signed CA
    std::filesystem::path server_certificate;  // PEM, signed by the CA
    std::filesystem::path server_key;          // PEM, the server certificate's key
};

// A CA and a server certificate for `server_host` (a DNS name) and
// 127.0.0.1, written under `dir` with file names starting with `prefix`.
// Fails the calling test on error.
[[nodiscard]] TestPki make_test_pki(const std::filesystem::path& dir, const std::string& prefix,
                                    const std::string& server_host = "localhost");

}  // namespace rivet::test
