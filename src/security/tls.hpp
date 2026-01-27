#pragma once

// TLS configuration through asio::ssl and OpenSSL 3, for the server and for
// clients (the SDK and tests).
//
// Policy, the same on both sides: TLS 1.2 or later (1.3 is negotiated when
// both ends offer it), OpenSSL security level 2 (at least 112-bit keys and
// no SHA-1 signatures), no compression, no renegotiation, and OpenSSL's
// default cipher lists. Clients verify the server's certificate chain against
// a CA file (or the system store) and check the host name or IP address.

#include <memory>
#include <string>

#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/ssl/stream.hpp>

#include <rivet/error.hpp>

namespace rivet::security {

// `certificate_chain_file` holds the server certificate first, then any
// intermediates (PEM); `private_key_file` its key (PEM). invalid_argument
// naming the file if either cannot be loaded or they do not match.
[[nodiscard]] Result<std::unique_ptr<asio::ssl::context>> make_server_tls_context(
    const std::string& certificate_chain_file, const std::string& private_key_file);

// Trusts the CAs in `ca_file` (PEM), or the system store when it is empty.
[[nodiscard]] Result<std::unique_ptr<asio::ssl::context>> make_client_tls_context(
    const std::string& ca_file);

// Sets SNI (for host names, not addresses) and makes the handshake fail
// unless the server's certificate matches `host`. Call before the handshake.
[[nodiscard]] Status prepare_client_stream(asio::ssl::stream<asio::ip::tcp::socket>& stream,
                                           const std::string& host);

}  // namespace rivet::security
