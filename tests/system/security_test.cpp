// Acceptance scenario 15 (spec section 17): with authentication required, a
// client without a valid credential can do nothing, and an authenticated
// principal only what the ACL grants it (docs/security/threat-model.md,
// sections 5 and 6). The credentials come from rivetd --generate-credential,
// as an operator would make them.

#include <csignal>
#include <fstream>
#include <map>
#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "system/system_fixture.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::Not;

constexpr std::string_view kAcl = R"([operator]
topic_create = "*"
topic_describe = "*"
topic_consume = "*"
cluster = "status, list_topics"

[writer]
topic_publish = "orders"

[reader]
topic_consume = "orders"
group_consume = "billing"
group_commit = "billing"
)";

struct Credential {
    std::string token;
    std::string entry;  // the credentials-file section
};

// rivetd prints the token on the first line and the file entry after it.
Credential generate(const std::string& name) {
    const CommandOutput out = run_command(RIVETD_PATH, {"--generate-credential", name});
    EXPECT_EQ(out.status, (ExitStatus{.exited = true, .code = 0})) << out.err;
    Credential c;
    const auto newline = out.out.find('\n');
    c.token = out.out.substr(0, newline);
    c.entry = newline == std::string::npos ? std::string() : out.out.substr(newline + 1);
    EXPECT_TRUE(c.token.starts_with("rvt_")) << out.out;
    EXPECT_THAT(c.entry, HasSubstr("[" + name + "]\ntoken_sha256 = "));
    return c;
}

class SecurityTest : public SystemTest {
  protected:
    void SetUp() override {
        // "unlisted" gets a well-formed token that the server never learns.
        for (const char* name : {"operator", "writer", "reader", "outsider", "unlisted"}) {
            credentials_[name] = generate(name);
        }
        write_credentials({"operator", "writer", "reader", "outsider"});
        write_acl(kAcl);
    }

    void write_credentials(const std::vector<std::string>& names) {
        std::ofstream out(credentials_file_, std::ios::trunc);
        for (const std::string& name : names) {
            out << credentials_.at(name).entry << "\n";
        }
    }
    void write_acl(std::string_view text) { std::ofstream(acl_file_, std::ios::trunc) << text; }

    std::unique_ptr<RivetdProcess> start_secured() {
        return start({.extra = {
                          {"security", "require_authentication = true"},
                          {"security", "credentials_file = \"" + credentials_file_.string() + "\""},
                          {"security", "acl_file = \"" + acl_file_.string() + "\""},
                      }});
    }

    // Connects as `principal`, authenticating with its token.
    Result<Client> as(const RivetdProcess& rivetd, const std::string& principal) {
        return connect(rivetd.port(), credentials_.at(principal).token);
    }

    std::map<std::string, Credential> credentials_;
    fs::path credentials_file_ = tmp_ / "credentials";
    fs::path acl_file_ = tmp_ / "acl";
};

TEST_F(SecurityTest, AClientWithoutAValidCredentialCanDoNothing) {
    auto rivetd = start_secured();
    ASSERT_NE(rivetd, nullptr);
    {
        auto op = as(*rivetd, "operator");
        ASSERT_TRUE(op.ok()) << op.error().to_string();
        ASSERT_TRUE(op->create_topic("orders", 1).ok());
    }

    // No token: every request is refused.
    auto anonymous = connect(rivetd->port());
    ASSERT_TRUE(anonymous.ok()) << anonymous.error().to_string();
    EXPECT_EQ(publish(*anonymous, "orders", 0, {"x"}).code(), ErrorCode::unauthenticated);
    EXPECT_EQ(anonymous->fetch("orders", 0, 0).code(), ErrorCode::unauthenticated);
    EXPECT_EQ(anonymous->create_topic("anything", 1).code(), ErrorCode::unauthenticated);
    EXPECT_EQ(anonymous->server_status().code(), ErrorCode::unauthenticated);

    // A token the server does not know, and a malformed one, fail the handshake.
    EXPECT_EQ(as(*rivetd, "unlisted").code(), ErrorCode::unauthenticated);
    EXPECT_EQ(connect(rivetd->port(), std::string("rvt_not-a-token")).code(),
              ErrorCode::unauthenticated);

    // Nothing was written, and no token reached the log.
    auto op = as(*rivetd, "operator");
    ASSERT_TRUE(op.ok()) << op.error().to_string();
    const auto orders = op->describe_topic("orders");
    ASSERT_TRUE(orders.ok());
    EXPECT_EQ(orders->partitions.at(0).high_watermark, 0U);
    EXPECT_EQ(op->describe_topic("anything").code(), ErrorCode::unknown_topic);
    const std::string log = rivetd->stderr_text();
    for (const auto& [name, credential] : credentials_) {
        EXPECT_THAT(log, Not(HasSubstr(credential.token))) << name << "'s token was logged";
    }
}

TEST_F(SecurityTest, EachPrincipalCanDoOnlyWhatItsGrantsAllow) {
    auto rivetd = start_secured();
    ASSERT_NE(rivetd, nullptr);
    auto op = as(*rivetd, "operator");
    auto writer = as(*rivetd, "writer");
    auto reader = as(*rivetd, "reader");
    auto outsider = as(*rivetd, "outsider");
    ASSERT_TRUE(op.ok() && writer.ok() && reader.ok()) << rivetd->describe();
    ASSERT_TRUE(outsider.ok()) << "a known credential with no grants still authenticates";

    // Administration: only the operator.
    ASSERT_TRUE(op->create_topic("orders", 1).ok());
    ASSERT_TRUE(op->create_topic("payments", 1).ok());
    EXPECT_TRUE(op->server_status().ok());
    for (Client* c : {&*writer, &*reader, &*outsider}) {
        EXPECT_EQ(c->create_topic("audit", 1).code(), ErrorCode::permission_denied);
        EXPECT_EQ(c->delete_topic("orders").code(), ErrorCode::permission_denied);
        EXPECT_EQ(c->server_status().code(), ErrorCode::permission_denied);
    }

    // Publishing: the writer, to orders only.
    EXPECT_TRUE(publish(*writer, "orders", 0, {"order-1"}).ok());
    EXPECT_EQ(publish(*writer, "payments", 0, {"payment-1"}).code(), ErrorCode::permission_denied);
    EXPECT_EQ(publish(*reader, "orders", 0, {"forged"}).code(), ErrorCode::permission_denied);
    EXPECT_EQ(publish(*outsider, "orders", 0, {"forged"}).code(), ErrorCode::permission_denied);
    EXPECT_EQ(publish(*op, "orders", 0, {"forged"}).code(), ErrorCode::permission_denied)
        << "creating topics does not grant publishing to them";

    // Consuming: the reader (and the operator), from orders only.
    const auto read = read_all(*reader, "orders", 0);
    ASSERT_TRUE(read.ok()) << read.error().to_string();
    EXPECT_THAT(*read, ElementsAre(ConsumedRecord{.offset = 0, .value = "order-1"}));
    EXPECT_EQ(reader->fetch("payments", 0, 0).code(), ErrorCode::permission_denied);
    EXPECT_EQ(writer->fetch("orders", 0, 0).code(), ErrorCode::permission_denied)
        << "publishing does not grant consuming";
    EXPECT_EQ(outsider->fetch("orders", 0, 0).code(), ErrorCode::permission_denied);
    EXPECT_EQ(outsider->describe_topic("orders").code(), ErrorCode::permission_denied);

    // Groups: the reader in billing, on topics it may consume.
    const auto member = join(*reader, "billing", {"orders"});
    ASSERT_TRUE(member.ok()) << member.error().to_string();
    EXPECT_TRUE(commit(*reader, "billing", member->member_id, member->generation,
                       {{.topic = "orders", .partition = 0, .offset = 1}})
                    .ok());
    EXPECT_EQ(join(*reader, "fraud", {"orders"}).code(), ErrorCode::permission_denied);
    EXPECT_EQ(join(*reader, "billing", {"payments"}).code(), ErrorCode::permission_denied);
    EXPECT_EQ(join(*writer, "billing", {"orders"}).code(), ErrorCode::permission_denied);
    EXPECT_EQ(committed(*outsider, "billing", "orders", 0).code(), ErrorCode::permission_denied);

    // Nothing denied left a trace.
    const auto orders = read_all(*op, "orders", 0);
    ASSERT_TRUE(orders.ok());
    EXPECT_THAT(*orders, ElementsAre(ConsumedRecord{.offset = 0, .value = "order-1"}));
    const auto payments = op->describe_topic("payments");
    ASSERT_TRUE(payments.ok());
    EXPECT_EQ(payments->partitions.at(0).high_watermark, 0U);
    const auto topics = op->list_topics();
    ASSERT_TRUE(topics.ok());
    std::vector<std::string> names;
    for (const auto& t : topics->topics) {
        names.push_back(t.name);
    }
    EXPECT_THAT(names, ElementsAre("orders", "payments"));
}

TEST_F(SecurityTest, RevocationOnSighupTakesEffectWithoutARestart) {
    auto rivetd = start_secured();
    ASSERT_NE(rivetd, nullptr);
    auto op = as(*rivetd, "operator");
    auto writer = as(*rivetd, "writer");
    ASSERT_TRUE(op.ok() && writer.ok());
    ASSERT_TRUE(op->create_topic("orders", 1).ok());
    ASSERT_TRUE(publish(*writer, "orders", 0, {"before"}).ok());

    // Withdraw the writer's grants and its credential, then reload.
    write_acl(std::string(kAcl.substr(0, kAcl.find("[writer]"))) + R"([reader]
topic_consume = "orders"
)");
    write_credentials({"operator", "reader", "outsider"});
    ASSERT_EQ(::kill(rivetd->pid(), SIGHUP), 0);

    // The open connection keeps its identity but loses the grant at once...
    EXPECT_TRUE(eventually([&] {
        return publish(*writer, "orders", 0, {"after"}).code() == ErrorCode::permission_denied;
    })) << rivetd->describe();
    // ...and the withdrawn token opens no new session.
    EXPECT_EQ(as(*rivetd, "writer").code(), ErrorCode::unauthenticated);
    EXPECT_TRUE(as(*rivetd, "operator").ok()) << "the other principals are unaffected";
    EXPECT_TRUE(rivetd->running()) << "a reload never stops the server";
}

}  // namespace
}  // namespace rivet::test
