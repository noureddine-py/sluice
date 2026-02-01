// rivetd's security settings end to end: the transport policy, the
// configuration rules, and a daemon serving authenticated TLS clients whose
// credentials and ACLs are reloaded in place.

#include <fstream>
#include <string>

#include <gtest/gtest.h>

#include "config/settings.hpp"
#include "daemon/daemon.hpp"
#include "integration/support/test_certs.hpp"
#include "integration/support/test_client.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/status_messages.hpp"
#include "security/token.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

void write_file(const std::filesystem::path& path, const std::string& text) {
    std::ofstream out(path, std::ios::trunc);
    out << text;
    ASSERT_TRUE(out.good()) << path;
}

std::string credential_entry(const std::string& principal, const std::string& token) {
    return "[" + principal + "]\ntoken_sha256 = \""
           + security::to_hex(security::sha256(as_bytes(token)).value()) + "\"\n";
}

Result<config::DaemonSettings> settings(const TempDir& dir, const std::string& extra) {
    return config::load_settings_text(
        "[server]\nport = 0\n[storage]\ndata_dir = \"" + (dir / "data").string()
        + "\"\ncreate_data_dir = true\n[metrics]\nenabled = false\n" + extra);
}

TEST(DaemonSecuritySettings, AuthenticationNeedsBothFilesAndTlsNeedsBothParts) {
    TempDir dir;
    EXPECT_EQ(settings(dir, "[security]\nrequire_authentication = true\n").code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(settings(dir, "[security]\ncredentials_file = \"c\"\n").code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(settings(dir, "[security]\ntls_certificate_file = \"cert.pem\"\n").code(),
              ErrorCode::invalid_argument);
    EXPECT_TRUE(settings(dir,
                         "[security]\nrequire_authentication = true\ncredentials_file = \"c\"\n"
                         "acl_file = \"a\"\n")
                    .ok());
}

TEST(DaemonSecuritySettings, RemoteListenersNeedTlsAndAuthentication) {
    TempDir dir;
    const std::string remote = "[server]\nlisten_address = \"0.0.0.0\"\n";
    const std::string auth =
        "require_authentication = true\ncredentials_file = \"c\"\nacl_file = \"a\"\n";
    const std::string tls = "tls_certificate_file = \"cert\"\ntls_private_key_file = \"key\"\n";
    const auto policy = [&](const std::string& security) {
        auto s = config::load_settings_text("[storage]\ndata_dir = \"" + (dir / "d").string()
                                            + "\"\n" + remote + "[security]\n" + security);
        EXPECT_TRUE(s.ok()) << s.error().to_string();
        return daemon::check_transport_policy(*s).code();
    };
    EXPECT_EQ(policy(""), ErrorCode::invalid_argument);
    EXPECT_EQ(policy(tls), ErrorCode::invalid_argument) << "TLS without authentication";
    EXPECT_EQ(policy(auth), ErrorCode::invalid_argument) << "authentication without TLS";
    EXPECT_EQ(policy(tls + auth), ErrorCode::ok);
}

TEST(DaemonSecurity, ServesAuthenticatedTlsClientsAndReloadsItsFiles) {
    TempDir dir;
    const TestPki pki = make_test_pki(dir.path(), "rivetd");
    const std::string admin_token = security::generate_token().value();
    const std::string reader_token = security::generate_token().value();
    const auto credentials = dir / "credentials.conf";
    const auto acl = dir / "acl.conf";
    write_file(credentials, credential_entry("admin", admin_token));
    write_file(acl, "[admin]\ncluster = \"status\"\n");

    auto s =
        settings(dir, "[security]\nrequire_authentication = true\ncredentials_file = \""
                          + credentials.string() + "\"\nacl_file = \"" + acl.string()
                          + "\"\ntls_certificate_file = \"" + pki.server_certificate.string()
                          + "\"\ntls_private_key_file = \"" + pki.server_key.string() + "\"\n");
    ASSERT_TRUE(s.ok()) << s.error().to_string();
    auto d = daemon::Daemon::start(*s);
    ASSERT_TRUE(d.ok()) << d.error().to_string();

    const auto connect_as = [&](const std::string& token) -> Result<std::unique_ptr<TestClient>> {
        RIVET_ASSIGN_OR_RETURN(std::unique_ptr<TestClient> client,
                               TestClient::connect_tls((*d)->port(), pki.ca_certificate.string()));
        RIVET_TRY(client->hello());
        RIVET_TRY(client->call(
            protocol::AuthenticateRequest{.mechanism = "token", .credential = to_bytes(token)}));
        return client;
    };
    auto admin = connect_as(admin_token);
    ASSERT_TRUE(admin.ok()) << admin.error().to_string();
    EXPECT_TRUE((*admin)->call(protocol::ServerStatusRequest{}).ok());
    EXPECT_EQ(connect_as(reader_token).code(), ErrorCode::unauthenticated);

    // A new principal appears once both files are reloaded.
    write_file(credentials,
               credential_entry("admin", admin_token) + credential_entry("reader", reader_token));
    write_file(acl, "[admin]\ncluster = \"status\"\n[reader]\ncluster = \"status\"\n");
    ASSERT_TRUE((*d)->reload_security().ok());
    auto reader = connect_as(reader_token);
    ASSERT_TRUE(reader.ok()) << reader.error().to_string();
    EXPECT_TRUE((*reader)->call(protocol::ServerStatusRequest{}).ok());

    // A broken file is refused and the files in force stay in force.
    write_file(acl, "[reader]\ncluster = \"everything\"\n");
    EXPECT_EQ((*d)->reload_security().code(), ErrorCode::invalid_argument);
    EXPECT_TRUE(connect_as(reader_token).ok());
    EXPECT_TRUE((*admin)->call(protocol::ServerStatusRequest{}).ok());

    (*d)->stop();
}

}  // namespace
}  // namespace rivet::test
