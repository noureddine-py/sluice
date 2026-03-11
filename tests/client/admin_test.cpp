// AlterTopicConfig and DescribeGroup end to end: the SDK, the dispatcher,
// the broker and the catalog of a real server, and the ACL rules for both.

#include <chrono>
#include <string>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/consumer.hpp>

#include "client/support/client_fixture.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;
using ::testing::HasSubstr;

class AdminTest : public ClientFixture {};

TEST_F(AdminTest, AltersTheMutableSettingsOfATopicDurably) {
    Client client = connect_client(options());
    const Result<TopicInfo> created = client.create_topic("orders", 2);
    ASSERT_TRUE(created.ok());
    const Result<TopicInfo> altered =
        client.alter_topic_config("orders", TopicSettings{.retention_ms = 3'600'000,
                                                          .retention_bytes = 1U << 30U,
                                                          .segment_ms = 600'000,
                                                          .max_batch_bytes = 1U << 20U});
    ASSERT_TRUE(altered.ok()) << altered.error().to_string();
    EXPECT_EQ(altered->config.retention_ms, 3'600'000);
    EXPECT_EQ(altered->config.retention_bytes, 1LL << 30);
    EXPECT_EQ(altered->config.segment_ms, 600'000);
    EXPECT_EQ(altered->config.max_batch_bytes, 1U << 20U);
    EXPECT_EQ(altered->config.durability, created->config.durability);
    EXPECT_EQ(altered->config.segment_bytes, created->config.segment_bytes);
    EXPECT_EQ(altered->partitions.size(), 2U);

    // Unlimited retention is -1; restating the current durability is fine.
    const Result<TopicInfo> unlimited = client.alter_topic_config(
        "orders", TopicSettings{.durability = created->config.durability, .retention_ms = -1});
    ASSERT_TRUE(unlimited.ok()) << unlimited.error().to_string();
    EXPECT_EQ(unlimited->config.retention_ms, -1);

    restart_server();
    const Result<TopicInfo> described = client.describe_topic("orders");
    ASSERT_TRUE(described.ok()) << described.error().to_string();
    EXPECT_EQ(described->config.retention_ms, -1);
    EXPECT_EQ(described->config.max_batch_bytes, 1U << 20U);
}

TEST_F(AdminTest, RefusesToChangeWhatIsFixedAtCreation) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("fixed", 1).ok());
    const Result<TopicInfo> durability =
        client.alter_topic_config("fixed", TopicSettings{.durability = Durability::os_buffered});
    EXPECT_EQ(durability.code(), ErrorCode::invalid_argument);
    EXPECT_THAT(durability.error().message(), HasSubstr("durability"));
    EXPECT_EQ(client.alter_topic_config("fixed", TopicSettings{.segment_bytes = 2U << 20U}).code(),
              ErrorCode::invalid_argument);
    const Result<TopicInfo> nothing = client.alter_topic_config("fixed", TopicSettings{});
    EXPECT_EQ(nothing.code(), ErrorCode::invalid_argument);
    EXPECT_THAT(nothing.error().message(), HasSubstr("no setting"));
    EXPECT_EQ(client.alter_topic_config("fixed", TopicSettings{.retention_ms = 0}).code(),
              ErrorCode::invalid_argument);  // retention is -1 or positive
    EXPECT_EQ(client.alter_topic_config("missing", TopicSettings{.retention_ms = 1}).code(),
              ErrorCode::unknown_topic);
}

TEST_F(AdminTest, DescribesMembersAssignmentPositionsAndLag) {
    Client client = connect_client(options());
    ASSERT_TRUE(client.create_topic("events", 2).ok());
    ASSERT_TRUE(client.publish("events", 0, records_of({"a", "b", "c", "d", "e"})).ok());
    ASSERT_TRUE(client.publish("events", 1, records_of({"x", "y", "z"})).ok());
    EXPECT_EQ(client.describe_group("auditors").code(), ErrorCode::not_found);

    Result<Consumer> consumer =
        Consumer::create(options(), ConsumerOptions{.group = "auditors", .topics = {"events"}});
    ASSERT_TRUE(consumer.ok()) << consumer.error().to_string();
    const std::vector<OffsetCommit> progress = {
        OffsetCommit{.topic = "events", .partition = 0, .offset = 3, .metadata = "halfway"}};
    ASSERT_TRUE(consumer->commit(progress).ok());

    const Result<GroupInfo> live = client.describe_group("auditors");
    ASSERT_TRUE(live.ok()) << live.error().to_string();
    EXPECT_EQ(live->group, "auditors");
    EXPECT_EQ(live->generation, consumer->generation());
    ASSERT_EQ(live->members.size(), 1U);
    const GroupMember& member = live->members[0];
    EXPECT_EQ(member.member_id, consumer->member_id());
    EXPECT_EQ(member.topics, std::vector<std::string>{"events"});
    EXPECT_EQ(member.assignment, consumer->assignment());
    EXPECT_GT(member.lease_remaining, milliseconds(0));
    ASSERT_EQ(live->positions.size(), 2U);
    EXPECT_EQ(live->positions[0], (GroupPosition{.topic = "events",
                                                 .partition = 0,
                                                 .committed = 3,
                                                 .metadata = "halfway",
                                                 .high_watermark = 5,
                                                 .lag = 2}));
    // Assigned, never committed: no lag to report.
    EXPECT_EQ(live->positions[1], (GroupPosition{.topic = "events",
                                                 .partition = 1,
                                                 .committed = {},
                                                 .metadata = {},
                                                 .high_watermark = 3,
                                                 .lag = {}}));

    ASSERT_TRUE(consumer->close().ok());
    const Result<GroupInfo> idle = client.describe_group("auditors");
    ASSERT_TRUE(idle.ok()) << idle.error().to_string();
    EXPECT_EQ(idle->generation, 0U);
    EXPECT_TRUE(idle->members.empty());
    ASSERT_EQ(idle->positions.size(), 1U);  // committed positions outlive the members
    EXPECT_EQ(idle->positions[0].lag, std::optional<std::uint64_t>(2));
}

TEST_F(AdminTest, EnforcesTopicAlterAndGroupDescribe) {
    constexpr std::string_view kAcl = R"(
[admin]
topic_create = "*"
topic_publish = "*"
topic_consume = "*"
group_commit = "shared"

[operator]
topic_alter = "ops-*"

[auditor]
group_describe = "shared"
topic_describe = "ops-visible"

[nobody]
cluster = "status"
)";
    secure_server(kAcl, {"admin", "operator", "auditor", "nobody"});
    Client admin = connect_client(options_as("admin"));
    for (const char* topic : {"ops-visible", "ops-hidden", "other"}) {
        ASSERT_TRUE(admin.create_topic(topic, 1).ok());
        ASSERT_TRUE(admin.publish(topic, 0, records_of({"r"})).ok());
    }
    const std::vector<OffsetCommit> manual = {
        OffsetCommit{.topic = "ops-hidden", .partition = 0, .offset = 1, .metadata = {}},
        OffsetCommit{.topic = "ops-visible", .partition = 0, .offset = 0, .metadata = {}}};
    ASSERT_TRUE(admin.commit_offsets("shared", "", 0, manual).ok());

    Client operator_client = connect_client(options_as("operator"));
    EXPECT_TRUE(
        operator_client.alter_topic_config("ops-hidden", TopicSettings{.retention_ms = 60'000})
            .ok());
    const Result<TopicInfo> denied =
        operator_client.alter_topic_config("other", TopicSettings{.retention_ms = 60'000});
    EXPECT_EQ(denied.code(), ErrorCode::permission_denied);

    Client auditor = connect_client(options_as("auditor"));
    const Result<GroupInfo> seen = auditor.describe_group("shared");
    ASSERT_TRUE(seen.ok()) << seen.error().to_string();
    ASSERT_EQ(seen->positions.size(), 1U);  // ops-hidden is not the auditor's to see
    EXPECT_EQ(seen->positions[0].topic, "ops-visible");
    EXPECT_EQ(seen->positions[0].lag, std::optional<std::uint64_t>(1));
    EXPECT_EQ(auditor.describe_group("private").code(), ErrorCode::permission_denied);

    Client nobody = connect_client(options_as("nobody"));
    EXPECT_EQ(nobody.describe_group("shared").code(), ErrorCode::permission_denied);
    EXPECT_EQ(nobody.alter_topic_config("ops-visible", TopicSettings{.retention_ms = 1}).code(),
              ErrorCode::permission_denied);
}

}  // namespace
}  // namespace rivet::test
