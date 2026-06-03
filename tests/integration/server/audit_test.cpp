// The audit log (src/server/audit.hpp): the file itself, and what a server
// records for authentication, denials and administrative requests.

#include "server/audit.hpp"

#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "integration/support/server_fixture.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/group_messages.hpp"
#include "security/token.hpp"
#include "support/batches.hpp"
#include "support/manual_clock.hpp"

namespace rivet::test {
namespace {

using ::testing::AllOf;
using ::testing::Contains;
using ::testing::HasSubstr;
using ::testing::Not;

std::string read_text(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::stringstream s;
    s << in.rdbuf();
    return s.str();
}

TEST(AuditLog, AppendsLinesToAPrivateFileAndReopensForRotation) {
    TempDir dir;
    ManualClock clock;
    const auto path = dir / "audit.log";
    auto log = server::AuditLog::open(path, clock);
    ASSERT_TRUE(log.ok()) << log.error().to_string();
    (*log)->record("admin", {{"principal", "ops"}, {"resource", "topic:orders"}});
    (*log)->record("permission_denied", {{"principal", "a b"}});

    struct stat st {};
    ASSERT_EQ(::stat(path.c_str(), &st), 0);
    EXPECT_EQ(st.st_mode & 0777U, 0600U) << "audit records are for the operator only";
    const std::string first = read_text(path);
    EXPECT_THAT(first, HasSubstr("event=admin principal=ops resource=topic:orders\n"));
    EXPECT_THAT(first, HasSubstr("event=permission_denied principal=\"a b\"\n"))
        << "values are quoted as in the operational log";

    // Rotation: rename the file, reopen, and new lines go to a new file.
    std::filesystem::rename(path, dir / "audit.log.1");
    (*log)->record("after_rename", {});
    ASSERT_TRUE((*log)->reopen().ok());
    (*log)->record("after_reopen", {});
    EXPECT_THAT(read_text(dir / "audit.log.1"), HasSubstr("event=after_rename"));
    EXPECT_THAT(read_text(path),
                AllOf(HasSubstr("event=after_reopen"), Not(HasSubstr("event=after_rename"))));
    EXPECT_EQ((*log)->stats().events, 4U);
    EXPECT_EQ((*log)->stats().write_failures, 0U);
}

TEST(AuditLog, AnUnwritablePathIsAnErrorAtOpen) {
    TempDir dir;
    ManualClock clock;
    EXPECT_EQ(server::AuditLog::open(dir / "missing" / "audit.log", clock).code(),
              ErrorCode::not_found);
}

// Keeps every recorded line, formatted as the file would hold it.
class CapturingAudit final : public server::AuditSink {
  public:
    void record(std::string_view event,
                std::initializer_list<obs::Field> fields) noexcept override {
        const std::scoped_lock lock(mu_);
        lines_.push_back(obs::Logger::format(0, obs::LogLevel::info, event, fields));
    }
    std::vector<std::string> lines() const {
        const std::scoped_lock lock(mu_);
        return lines_;
    }
    // Lines whose event is `event`. The event is the third field of every
    // line; matching " event=..." anywhere would also match client text
    // quoted inside a value (Noureddine Mermoune's review).
    std::vector<std::string> with(std::string_view event) const {
        std::vector<std::string> out;
        for (const std::string& line : lines()) {
            const std::size_t level = line.find(" level=");
            const std::size_t at = line.find(" event=", level);
            if (level == std::string::npos || at == std::string::npos
                || at != line.find(' ', level + 1)) {
                continue;  // not the field right after level=
            }
            const std::size_t begin = at + std::string_view(" event=").size();
            if (line.substr(begin, line.find(' ', begin) - begin) == event) {
                out.push_back(line);
            }
        }
        return out;
    }

  private:
    mutable std::mutex mu_;
    std::vector<std::string> lines_;
};

constexpr std::string_view kAcl = R"(
[ops]
topic_create = "*"
topic_delete = "*"
topic_alter = "*"
group_commit = "*"
topic_consume = "*"

[app]
topic_publish = "orders"
topic_consume = "orders"
)";

class AuditTest : public ServerFixture {
  protected:
    void SetUp() override {
        std::string credentials;
        for (const std::string name : {"ops", "app"}) {
            tokens_[name] = security::generate_token().value();
            credentials += "[" + name + "]\ntoken_sha256 = \""
                           + security::to_hex(security::sha256(as_bytes(tokens_[name])).value())
                           + "\"\n";
        }
        authenticator_ = std::make_unique<server::TokenAuthenticator>(
            security::CredentialSet::parse(credentials).value(), system_clock());
        authorizer_ =
            std::make_unique<server::AclAuthorizer>(security::AclSet::parse(kAcl).value());
        start_server(test_config(), {.authenticator = authenticator_.get(),
                                     .authorizer = authorizer_.get(),
                                     .tls = nullptr,
                                     .audit = &audit_});
    }

    std::unique_ptr<TestClient> session_as(const std::string& principal) {
        std::unique_ptr<TestClient> client = open_session();
        if (!client) {
            return nullptr;
        }
        const auto authenticated = client->call(protocol::AuthenticateRequest{
            .mechanism = "token", .credential = to_bytes(tokens_.at(principal))});
        EXPECT_TRUE(authenticated.ok()) << authenticated.error().to_string();
        return authenticated.ok() ? std::move(client) : nullptr;
    }

    CapturingAudit audit_;
    std::map<std::string, std::string> tokens_;
    std::unique_ptr<server::TokenAuthenticator> authenticator_;
    std::unique_ptr<server::AclAuthorizer> authorizer_;
};

TEST_F(AuditTest, AuthenticationIsRecordedWithoutTheCredential) {
    std::unique_ptr<TestClient> ops = session_as("ops");
    ASSERT_TRUE(ops);
    std::unique_ptr<TestClient> stranger = open_session();
    ASSERT_TRUE(stranger);
    const std::string guessed = security::generate_token().value();
    EXPECT_EQ(stranger
                  ->call(protocol::AuthenticateRequest{.mechanism = "token",
                                                       .credential = to_bytes(guessed)})
                  .code(),
              ErrorCode::unauthenticated);

    const auto ok = audit_.with("authenticated");
    ASSERT_EQ(ok.size(), 1U);
    EXPECT_THAT(ok[0], AllOf(HasSubstr("principal=ops"), HasSubstr("peer=127.0.0.1:"),
                             HasSubstr("mechanism=token")));
    const auto failed = audit_.with("authentication_failed");
    ASSERT_EQ(failed.size(), 1U);
    EXPECT_THAT(failed[0], HasSubstr("reason=\"invalid credential\""));
    for (const std::string& line : audit_.lines()) {
        EXPECT_THAT(line, Not(HasSubstr(guessed))) << "no credential, not even a guessed one";
        EXPECT_THAT(line, Not(HasSubstr(tokens_["ops"])));
    }
}

TEST_F(AuditTest, DenialsAndAdministrationAreRecordedWithTheirOutcomeButTrafficIsNot) {
    std::unique_ptr<TestClient> ops = session_as("ops");
    std::unique_ptr<TestClient> app = session_as("app");
    ASSERT_TRUE(ops && app);
    ASSERT_TRUE(
        ops->call(protocol::CreateTopicRequest{.name = "orders", .partitions = 1, .config = {}})
            .ok());
    EXPECT_EQ(
        ops->call(protocol::CreatePartitionsRequest{.name = "missing", .partitions = 2}).code(),
        ErrorCode::unknown_topic);
    EXPECT_EQ(app->call(protocol::DeleteTopicRequest{.name = "orders"}).code(),
              ErrorCode::permission_denied);
    // Traffic: a publish and a fetch, allowed.
    ASSERT_TRUE(app->call(protocol::PublishRequest{
                              .topic = "orders", .partition = 0, .batch = make_batch(0, {"x"})})
                    .ok());
    ASSERT_TRUE(app->fetch({.topic = "orders", .partition = 0, .max_bytes = 1U << 20U}).ok());
    // A manual reset of a group's positions is administration.
    ASSERT_TRUE(ops->call(protocol::CommitOffsetsRequest{
                              .group = "billing",
                              .member_id = {},
                              .generation = 0,
                              .entries = {{.topic = "orders", .partition = 0, .offset = 1}}})
                    .ok());

    const auto admin = audit_.with("admin");
    ASSERT_EQ(admin.size(), 3U) << ::testing::PrintToString(audit_.lines());
    EXPECT_THAT(admin[0], AllOf(HasSubstr("principal=ops"), HasSubstr("request=create_topic"),
                                HasSubstr("resource=topic:orders"), HasSubstr("outcome=ok")));
    EXPECT_THAT(admin[1],
                AllOf(HasSubstr("request=create_partitions"), HasSubstr("resource=topic:missing"),
                      HasSubstr("outcome=unknown_topic"), HasSubstr("detail=")));
    EXPECT_THAT(admin[2], AllOf(HasSubstr("request=commit_offsets"),
                                HasSubstr("resource=group:billing"), HasSubstr("outcome=ok")));

    const auto denied = audit_.with("permission_denied");
    ASSERT_EQ(denied.size(), 1U);
    EXPECT_THAT(denied[0],
                AllOf(HasSubstr("principal=app"), HasSubstr("peer=127.0.0.1:"),
                      HasSubstr("request=delete_topic"), HasSubstr("resource=topic:orders"),
                      HasSubstr("operation=delete")));
    for (const std::string& line : audit_.lines()) {
        EXPECT_THAT(line, Not(HasSubstr("request=publish")));
        EXPECT_THAT(line, Not(HasSubstr("request=fetch")));
    }
}

}  // namespace
}  // namespace rivet::test
