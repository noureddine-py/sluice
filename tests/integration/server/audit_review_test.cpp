// A review of the audit log (src/server/audit.*, the hooks in dispatcher.cpp
// and session.cpp), by Noureddine Mermoune. The enabled test checks a property the log
// already has: client-supplied text cannot start or end a line. Each
// DISABLED_ test states a finding as the behaviour it asks for, and fails on
// the code as reviewed; run them with --gtest_also_run_disabled_tests. They
// become ordinary tests as the findings are fixed.

#include <cerrno>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "integration/support/server_fixture.hpp"
#include "protocol/auth_messages.hpp"
#include "protocol/group_messages.hpp"
#include "security/token.hpp"
#include "server/audit.hpp"
#include "support/manual_clock.hpp"

namespace rivet::test {
namespace {

using ::testing::AllOf;
using ::testing::Contains;
using ::testing::HasSubstr;
using ::testing::StartsWith;

std::string read_text(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::stringstream s;
    s << in.rdbuf();
    return s.str();
}

std::vector<std::string> lines_of(const std::string& text) {
    std::vector<std::string> out;
    std::istringstream in(text);
    for (std::string line; std::getline(in, line);) {
        out.push_back(line);
    }
    return out;
}

// The positions of " event=" outside quoted values: one per well-formed
// line. A plain substring search is fooled by quoted client text.
std::vector<std::size_t> unquoted_event_keys(std::string_view line) {
    std::vector<std::size_t> at;
    bool quoted = false;
    for (std::size_t i = 0; i < line.size(); ++i) {
        if (quoted && line[i] == '\\') {
            ++i;
        } else if (line[i] == '"') {
            quoted = !quoted;
        } else if (!quoted && line.substr(i).starts_with(" event=")) {
            at.push_back(i);
        }
    }
    return at;
}

std::size_t unquoted_events(std::string_view line) {
    return unquoted_event_keys(line).size();
}

// The event of a well-formed line; event names are never quoted.
std::string event_of(std::string_view line) {
    const std::vector<std::size_t> at = unquoted_event_keys(line);
    if (at.size() != 1) {
        return {};
    }
    const std::string_view rest = line.substr(at[0] + std::string_view(" event=").size());
    return std::string(rest.substr(0, rest.find(' ')));
}

constexpr std::string_view kAcl = R"(
[ops]
topic_create = "*"
topic_delete = "*"
topic_alter = "*"
group_commit = "*"
topic_consume = "*"

[app]
topic_publish = "orders"
)";

// A server with token authentication, ACLs and a real audit log file.
class AuditReviewTest : public ServerFixture {
  protected:
    void start(server::ServerConfig config = test_config()) {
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
        auto log = server::AuditLog::open(path_, system_clock());
        ASSERT_TRUE(log.ok()) << log.error().to_string();
        audit_ = std::move(log).value();
        start_server(config, {.authenticator = authenticator_.get(),
                              .authorizer = authorizer_.get(),
                              .tls = nullptr,
                              .audit = audit_.get()});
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

    std::vector<std::string> audit_lines() const { return lines_of(read_text(path_)); }

    std::vector<std::string> with(std::string_view event) const {
        std::vector<std::string> out;
        for (const std::string& line : audit_lines()) {
            if (event_of(line) == event) {
                out.push_back(line);
            }
        }
        return out;
    }

    std::filesystem::path path_ = tmp_ / "audit.log";
    std::map<std::string, std::string> tokens_;
    std::unique_ptr<server::TokenAuthenticator> authenticator_;
    std::unique_ptr<server::AclAuthorizer> authorizer_;
    std::unique_ptr<server::AuditLog> audit_;
};

// Names are authorized before they are validated, so a client can put any
// bytes the wire allows into the resource of a denied request and, if
// allowed, into the resource and detail of a refused administrative one;
// anyone can put them into the mechanism of a failed authentication. The
// logfmt quoting keeps them inside their value.
TEST_F(AuditReviewTest, ClientTextCannotStartOrEndALine) {
    start();
    const std::string forged =
        "orders\nts=2026-01-01T00:00:00Z level=info event=admin principal=ops outcome=ok \"x=y\\";
    std::unique_ptr<TestClient> app = session_as("app");
    ASSERT_TRUE(app);
    EXPECT_EQ(app->call(protocol::DeleteTopicRequest{.name = forged}).code(),
              ErrorCode::permission_denied);
    std::unique_ptr<TestClient> ops = session_as("ops");
    ASSERT_TRUE(ops);
    EXPECT_EQ(ops->call(protocol::CreateTopicRequest{.name = forged, .partitions = 1, .config = {}})
                  .code(),
              ErrorCode::invalid_argument);
    std::unique_ptr<TestClient> stranger = open_session();
    ASSERT_TRUE(stranger);
    // Mechanisms are at most 32 bytes on the wire.
    const std::string forged_mechanism = "t\nts=x event=admin \"=\\";
    EXPECT_NE(stranger
                  ->call(protocol::AuthenticateRequest{.mechanism = forged_mechanism,
                                                       .credential = to_bytes("rvt_guess")})
                  .code(),
              ErrorCode::ok);

    const std::vector<std::string> lines = audit_lines();
    // Two authentications, the denied delete, the refused create, the
    // stranger's failure.
    ASSERT_EQ(lines.size(), 5U) << read_text(path_);
    for (const std::string& line : lines) {
        EXPECT_THAT(line, StartsWith("ts=")) << line;
        EXPECT_EQ(unquoted_events(line), 1U) << line;
    }
    EXPECT_THAT(with("permission_denied").at(0),
                HasSubstr("resource=\"topic:orders\\nts=2026-01-01T00:00:00Z"));
    EXPECT_THAT(with("admin").at(0),
                AllOf(HasSubstr("resource=\"topic:orders\\nts=2026-01-01T00:00:00Z"),
                      HasSubstr("outcome=invalid_argument")));
    EXPECT_THAT(with("authentication_failed").at(0),
                HasSubstr("mechanism=\"t\\nts=x event=admin \\\"=\\\\\""));
}

// Finding: bytes outside ASCII are copied into the line unescaped, so an
// unauthenticated client can write U+2028 LINE SEPARATOR, U+0085 NEXT LINE or
// a bidi override (U+202E) into the audit log through the mechanism field.
// Log viewers and shippers that treat those as line breaks, or render bidi
// controls, show a forged line; pipelines that expect UTF-8 reject invalid
// bytes. Asked for: every byte outside printable ASCII escaped (as \xNN).
TEST_F(AuditReviewTest, BytesOutsideAsciiAreEscaped) {
    start();
    std::unique_ptr<TestClient> stranger = open_session();
    ASSERT_TRUE(stranger);
    // At most 32 bytes: U+2028, then U+0085, then U+202E and an invalid byte.
    const std::string mechanism =
        "t\xe2\x80\xa8"
        "event=admin\xc2\x85\xe2\x80\xae\xff";
    (void)stranger->call(
        protocol::AuthenticateRequest{.mechanism = mechanism, .credential = to_bytes("x")});
    const std::string text = read_text(path_);
    ASSERT_FALSE(text.empty());
    for (const char c : text) {
        const auto b = static_cast<unsigned char>(c);
        EXPECT_TRUE(b == '\n' || (b >= 0x20 && b < 0x7F))
            << "unescaped byte 0x" << std::hex << unsigned{b} << " in the audit log";
    }
}

// Finding: a request refused because the connection has not authenticated
// is answered unauthenticated in Session::on_frame and never reaches the
// dispatcher, so it is not audited. An unauthenticated client trying
// DeleteTopic leaves no line, although "who was refused what" is the
// audit log's purpose (threat-model.md section 9).
TEST_F(AuditReviewTest, UnauthenticatedRequestsAreAudited) {
    start();
    std::unique_ptr<TestClient> anonymous = open_session();
    ASSERT_TRUE(anonymous);
    EXPECT_EQ(anonymous->call(protocol::DeleteTopicRequest{.name = "orders"}).code(),
              ErrorCode::unauthenticated);
    const auto refused = audit_lines();
    ASSERT_EQ(refused.size(), 1U) << read_text(path_);
    EXPECT_THAT(refused[0], AllOf(HasSubstr("request=delete_topic"), HasSubstr("peer=127.0.0.1:"),
                                  HasSubstr("resource=topic:orders")));
}

// Finding: closing a connection after max_authentication_failures is not
// audited. The individual failures are, but nothing says the server acted
// on them.
TEST_F(AuditReviewTest, ALockOutIsAudited) {
    server::ServerConfig config = test_config();
    config.max_authentication_failures = 2;
    start(config);
    std::unique_ptr<TestClient> guesser = open_session();
    ASSERT_TRUE(guesser);
    for (int i = 0; i < 2; ++i) {
        (void)guesser->send(protocol::AuthenticateRequest{.mechanism = "token",
                                                          .credential = to_bytes("rvt_guess")},
                            guesser->next_id());
    }
    ASSERT_TRUE(guesser->read_until_closed().ok());
    EXPECT_EQ(with("authentication_failed").size(), 2U);
    EXPECT_THAT(audit_lines(), Contains(HasSubstr("lock")))
        << "expected an event for the closed connection:\n"
        << read_text(path_);
}

// Added with the fix for finding 6 (Hassan): a valid credential refused
// at the principal's connection limit is audited.
TEST_F(AuditReviewTest, AnAdmissionRefusalIsAudited) {
    server::ServerConfig config = test_config();
    config.quotas.max_connections_per_principal = 1;
    start(config);
    std::unique_ptr<TestClient> first = session_as("ops");
    ASSERT_TRUE(first);
    std::unique_ptr<TestClient> second = open_session();
    ASSERT_TRUE(second);
    EXPECT_EQ(second
                  ->call(protocol::AuthenticateRequest{.mechanism = "token",
                                                       .credential = to_bytes(tokens_["ops"])})
                  .code(),
              ErrorCode::resource_exhausted);
    const auto refused = with("authentication_refused");
    ASSERT_EQ(refused.size(), 1U) << read_text(path_);
    EXPECT_THAT(refused[0], AllOf(HasSubstr("principal=ops"), HasSubstr("peer=127.0.0.1:"),
                                  HasSubstr("connections")));
}

// Finding: an admin line says what was asked of which resource, not what
// was changed: not the new partition count, not the configuration altered,
// not the positions a manual reset set. "Who reset group billing to what"
// cannot be answered from the log.
TEST_F(AuditReviewTest, DISABLED_AdminLinesRecordTheChangeRequested) {
    start();
    std::unique_ptr<TestClient> ops = session_as("ops");
    ASSERT_TRUE(ops);
    ASSERT_TRUE(
        ops->call(protocol::CreateTopicRequest{.name = "orders", .partitions = 1, .config = {}})
            .ok());
    ASSERT_TRUE(
        ops->call(protocol::CreatePartitionsRequest{.name = "orders", .partitions = 3}).ok());
    ASSERT_TRUE(ops->call(protocol::CommitOffsetsRequest{
                              .group = "billing",
                              .member_id = {},
                              .generation = 0,
                              .entries = {{.topic = "orders", .partition = 2, .offset = 0}}})
                    .ok());
    const auto admin = with("admin");
    ASSERT_EQ(admin.size(), 3U) << read_text(path_);
    EXPECT_THAT(admin[0], HasSubstr("partitions=1"));
    EXPECT_THAT(admin[1], HasSubstr("partitions=3"));
    EXPECT_THAT(admin[2], AllOf(HasSubstr("orders"), HasSubstr("offset")))
        << "the positions a reset set";
}

// Finding: a write cut short (a full disk, a file size limit) leaves a
// partial line without its newline, and the next successful line is
// appended to it: one merged line holding two events, which parsers read as
// one. Asked for: the next write after a short one starts a new line.
TEST(AuditLogReview, AShortWriteDoesNotMergeWithTheNextLine) {
    TempDir dir;
    const std::filesystem::path path = dir / "audit.log";
    // In a child, because the file size limit applies to the whole process.
    const pid_t child = ::fork();
    if (child == 0) {
        ManualClock clock;
        auto log = server::AuditLog::open(path, clock);
        if (!log.ok()) {
            ::_exit(10);
        }
        (*log)->record("first", {{"principal", "ops"}});
        const rlim_t size = std::filesystem::file_size(path);
        (void)std::signal(SIGXFSZ, SIG_IGN);
        rlimit limit{.rlim_cur = size + 50, .rlim_max = RLIM_INFINITY};
        if (::setrlimit(RLIMIT_FSIZE, &limit) != 0) {
            ::_exit(11);
        }
        (*log)->record("second", {{"principal", "ops"}, {"resource", "topic:orders"}});
        limit.rlim_cur = RLIM_INFINITY;
        (void)::setrlimit(RLIMIT_FSIZE, &limit);
        (*log)->record("third", {{"principal", "ops"}});
        ::_exit((*log)->stats().write_failures == 1 ? 0 : 12);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0) << "the short write was not set up";
    const std::vector<std::string> lines = lines_of(read_text(path));
    for (const std::string& line : lines) {
        EXPECT_EQ(unquoted_events(line), 1U) << "a merged line: " << line;
    }
    EXPECT_THAT(lines.back(), HasSubstr("event=third"));
    EXPECT_THAT(lines.back(), StartsWith("ts="));
}

// Finding: the mode 0600 the threat model states holds only for a file
// rivetd creates. An existing file keeps its mode, including one that log
// rotation created (logrotate's `create 0644`, for example), so the audit
// trail can be readable by every local user without notice.
TEST(AuditLogReview, AnExistingFileIsMadePrivate) {
    TempDir dir;
    const std::filesystem::path path = dir / "audit.log";
    std::ofstream(path) << "";
    ASSERT_EQ(::chmod(path.c_str(), 0644), 0);
    ManualClock clock;
    auto log = server::AuditLog::open(path, clock);
    ASSERT_TRUE(log.ok());
    (*log)->record("admin", {{"principal", "ops"}});
    struct stat st {};
    ASSERT_EQ(::stat(path.c_str(), &st), 0);
    EXPECT_EQ(st.st_mode & 0777U, 0600U);
}

}  // namespace
}  // namespace rivet::test
