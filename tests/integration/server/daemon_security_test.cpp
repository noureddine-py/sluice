// rivetd's security settings end to end: the transport policy, the
// configuration rules, and a daemon serving authenticated TLS clients whose
// credentials and ACLs are reloaded in place.

#include <csignal>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <thread>
#include <unistd.h>

#include <gtest/gtest.h>

#include "config/settings.hpp"
#include "daemon/daemon.hpp"
#include "integration/support/test_certs.hpp"
#include "integration/support/test_client.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/partition_messages.hpp"
#include "protocol/status_messages.hpp"
#include "protocol/topic_messages.hpp"
#include "security/token.hpp"
#include "support/batches.hpp"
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

TEST(DaemonQuotas, LoadsThePolicyFileAndReloadsItInPlace) {
    TempDir dir;
    const auto policy = dir / "quotas.conf";
    write_file(policy, "# no rules yet\n");
    auto s = settings(
        dir, "[quotas]\npolicy_file = \"" + policy.string() + "\"\nmax_publish_delay = 0\n");
    ASSERT_TRUE(s.ok()) << s.error().to_string();
    auto d = daemon::Daemon::start(*s);
    ASSERT_TRUE(d.ok()) << d.error().to_string();
    auto client = TestClient::connect((*d)->port());
    ASSERT_TRUE(client.ok()) << client.error().to_string();
    ASSERT_TRUE((*client)->hello().ok());
    ASSERT_TRUE(
        (*client)
            ->call(protocol::CreateTopicRequest{.name = "metered", .partitions = 1, .config = {}})
            .ok());
    const Bytes batch = make_batch(0, {std::string(90U << 10U, 'm')});
    const auto publish = [&] {
        return (*client)
            ->call(protocol::PublishRequest{.topic = "metered", .partition = 0, .batch = batch})
            .code();
    };
    EXPECT_EQ(publish(), ErrorCode::ok);
    EXPECT_EQ(publish(), ErrorCode::ok) << "no rule: no limit";

    // A rule takes effect for the open connection once reloaded.
    write_file(policy, "topic metered publish 100KiB\n");
    ASSERT_TRUE((*d)->reload_quota_policy().ok());
    EXPECT_EQ(publish(), ErrorCode::ok);
    EXPECT_EQ(publish(), ErrorCode::throttled) << "10 KiB left and no delay allowed";

    // A broken file is refused, and the policy in force stays in force.
    write_file(policy, "topic metered publish nothing\n");
    const Status broken = (*d)->reload_quota_policy();
    EXPECT_EQ(broken.code(), ErrorCode::invalid_argument);
    EXPECT_NE(broken.error().message().find("line 1"), std::string::npos)
        << broken.error().to_string();
    EXPECT_EQ(publish(), ErrorCode::throttled);

    const std::string metrics = (*d)->metrics().render_prometheus();
    EXPECT_NE(metrics.find("rivet_quota_throttled_total{quota=\"topic\"} 2\n"), std::string::npos)
        << metrics;
    EXPECT_NE(metrics.find("rivet_quota_policy_rules 1\n"), std::string::npos);
    (*d)->stop();
}

TEST(DaemonQuotas, AnUnusablePolicyFileStopsStartup) {
    TempDir dir;
    const auto policy = dir / "quotas.conf";
    auto missing = settings(dir, "[quotas]\npolicy_file = \"" + policy.string() + "\"\n");
    ASSERT_TRUE(missing.ok());
    const auto not_started = daemon::Daemon::start(*missing);
    ASSERT_FALSE(not_started.ok());
    EXPECT_NE(not_started.error().message().find("quota policy file"), std::string::npos)
        << not_started.error().to_string();

    write_file(policy, "topic orders publish 1KiB\ntopic orders publish 2KiB\n");
    const auto refused = daemon::Daemon::start(*missing);
    ASSERT_FALSE(refused.ok());
    EXPECT_EQ(refused.code(), ErrorCode::invalid_argument);
    EXPECT_NE(refused.error().message().find("line 2"), std::string::npos)
        << refused.error().to_string();
    // The failed starts released the data directory.
    write_file(policy, "topic orders publish 1KiB\n");
    auto started = daemon::Daemon::start(*missing);
    ASSERT_TRUE(started.ok()) << started.error().to_string();
    (*started)->stop();
}

std::string read_whole(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

TEST(DaemonAudit, WritesTheAuditLogAndReopensItOnSighup) {
    TempDir dir;
    const auto audit = dir / "audit.log";
    auto s = settings(dir, "[security]\naudit_log = \"" + audit.string() + "\"\n");
    ASSERT_TRUE(s.ok()) << s.error().to_string();
    auto d = daemon::Daemon::start(*s);
    ASSERT_TRUE(d.ok()) << d.error().to_string();
    EXPECT_NE(read_whole(audit).find("event=audit_started"), std::string::npos);

    auto client = TestClient::connect((*d)->port());
    ASSERT_TRUE(client.ok()) << client.error().to_string();
    ASSERT_TRUE((*client)->hello().ok());
    const auto create = [&](const std::string& name) {
        return (*client)
            ->call(protocol::CreateTopicRequest{.name = name, .partitions = 1, .config = {}})
            .ok();
    };
    ASSERT_TRUE(create("before"));
    EXPECT_NE(read_whole(audit).find(
                  "request=create_topic resource=topic:before change=\"partitions=1\" outcome=ok"),
              std::string::npos)
        << "development mode audits as 'anonymous'";

    // Rotation as logrotate does it: rename, then SIGHUP.
    std::filesystem::rename(audit, dir / "audit.log.1");
    ASSERT_EQ(::kill(::getpid(), SIGHUP), 0);
    for (int i = 0; i < 400 && !std::filesystem::exists(audit); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_TRUE(std::filesystem::exists(audit)) << "SIGHUP reopened the path";
    ASSERT_TRUE(create("after"));
    const std::string rotated = read_whole(dir / "audit.log.1");
    const std::string current = read_whole(audit);
    EXPECT_NE(rotated.find("resource=topic:before"), std::string::npos);
    EXPECT_EQ(rotated.find("resource=topic:after"), std::string::npos);
    EXPECT_NE(current.find("resource=topic:after"), std::string::npos);

    const std::string metrics = (*d)->metrics().render_prometheus();
    EXPECT_NE(metrics.find("rivet_audit_events_total 3\n"), std::string::npos) << metrics;
    EXPECT_NE(metrics.find("rivet_audit_write_failures_total 0\n"), std::string::npos);

    // A reopen that fails keeps the open file and says so in it.
    std::filesystem::rename(audit, dir / "audit.log.2");
    std::filesystem::permissions(dir.path(), std::filesystem::perms::owner_write,
                                 std::filesystem::perm_options::remove);
    ASSERT_EQ(::kill(::getpid(), SIGHUP), 0);
    bool noted = false;
    for (int i = 0; i < 400 && !noted; ++i) {
        noted =
            read_whole(dir / "audit.log.2").find("event=audit_reopen_failed") != std::string::npos;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::filesystem::permissions(dir.path(), std::filesystem::perms::owner_write,
                                 std::filesystem::perm_options::add);
    EXPECT_TRUE(noted) << read_whole(dir / "audit.log.2");
    EXPECT_FALSE(std::filesystem::exists(audit));

    (*d)->stop();
    EXPECT_NE(read_whole(dir / "audit.log.2").find("event=audit_stopped"), std::string::npos)
        << "an orderly stop is the last line";
}

TEST(DaemonAudit, AnAuditLogThatCannotBeOpenedStopsStartup) {
    TempDir dir;
    auto s =
        settings(dir, "[security]\naudit_log = \"" + (dir / "no" / "audit.log").string() + "\"\n");
    ASSERT_TRUE(s.ok());
    const auto refused = daemon::Daemon::start(*s);
    ASSERT_FALSE(refused.ok());
    EXPECT_NE(refused.error().message().find("audit log"), std::string::npos)
        << refused.error().to_string();
}
}  // namespace
}  // namespace rivet::test
