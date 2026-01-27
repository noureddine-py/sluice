#include "security/tls.hpp"

#include <asio/ip/address.hpp>
#include <asio/ssl/host_name_verification.hpp>
#include <openssl/ssl.h>

#include "base/try.hpp"

namespace rivet::security {
namespace {

constexpr int kSecurityLevel = 2;

Status apply_common_policy(asio::ssl::context& context) {
    SSL_CTX* native = context.native_handle();
    if (SSL_CTX_set_min_proto_version(native, TLS1_2_VERSION) != 1) {
        return make_error(ErrorCode::internal, "cannot require TLS 1.2 or later");
    }
    SSL_CTX_set_security_level(native, kSecurityLevel);
    SSL_CTX_set_options(native, SSL_OP_NO_COMPRESSION | SSL_OP_NO_RENEGOTIATION);
    return {};
}

}  // namespace

Result<std::unique_ptr<asio::ssl::context>> make_server_tls_context(
    const std::string& certificate_chain_file, const std::string& private_key_file) {
    auto context = std::make_unique<asio::ssl::context>(asio::ssl::context::tls_server);
    RIVET_TRY(apply_common_policy(*context));
    SSL_CTX_set_options(context->native_handle(), SSL_OP_CIPHER_SERVER_PREFERENCE);
    asio::error_code ec;
    context->use_certificate_chain_file(certificate_chain_file, ec);
    if (ec) {
        return make_error(ErrorCode::invalid_argument, "TLS certificate chain {}: {}",
                          certificate_chain_file, ec.message());
    }
    context->use_private_key_file(private_key_file, asio::ssl::context::pem, ec);
    if (ec) {
        // The message names the file, never its contents.
        return make_error(ErrorCode::invalid_argument, "TLS private key {}: {}", private_key_file,
                          ec.message());
    }
    if (SSL_CTX_check_private_key(context->native_handle()) != 1) {
        return make_error(ErrorCode::invalid_argument,
                          "TLS private key {} does not match the certificate in {}",
                          private_key_file, certificate_chain_file);
    }
    return context;
}

Result<std::unique_ptr<asio::ssl::context>> make_client_tls_context(const std::string& ca_file) {
    auto context = std::make_unique<asio::ssl::context>(asio::ssl::context::tls_client);
    RIVET_TRY(apply_common_policy(*context));
    asio::error_code ec;
    if (ca_file.empty()) {
        context->set_default_verify_paths(ec);
    } else {
        context->load_verify_file(ca_file, ec);
    }
    if (ec) {
        return make_error(ErrorCode::invalid_argument, "TLS CA file {}: {}",
                          ca_file.empty() ? std::string("(system store)") : ca_file, ec.message());
    }
    context->set_verify_mode(asio::ssl::verify_peer, ec);
    if (ec) {
        return make_error(ErrorCode::internal, "cannot enable peer verification: {}", ec.message());
    }
    return context;
}

Status prepare_client_stream(asio::ssl::stream<asio::ip::tcp::socket>& stream,
                             const std::string& host) {
    asio::error_code not_an_address;
    (void)asio::ip::make_address(host, not_an_address);
    // SNI carries host names only (RFC 6066 section 3).
    if (not_an_address) {
        // SSL_set_tlsext_host_name is a macro around this call, with a C cast.
        if (SSL_ctrl(stream.native_handle(), SSL_CTRL_SET_TLSEXT_HOSTNAME,
                     TLSEXT_NAMETYPE_host_name, const_cast<char*>(host.c_str()))
            != 1) {
            return make_error(ErrorCode::invalid_argument, "cannot set TLS server name {}", host);
        }
    }
    asio::error_code ec;
    stream.set_verify_callback(asio::ssl::host_name_verification(host), ec);
    if (ec) {
        return make_error(ErrorCode::internal, "cannot enable host name verification: {}",
                          ec.message());
    }
    return {};
}

}  // namespace rivet::security
