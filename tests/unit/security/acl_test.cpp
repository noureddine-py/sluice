#include "security/acl.hpp"

#include <string>

#include <gtest/gtest.h>

namespace rivet::security {
namespace {

using enum Operation;

AclSet parse(std::string_view text) {
    Result<AclSet> acl = AclSet::parse(text);
    EXPECT_TRUE(acl.ok()) << acl.error().to_string();
    return acl.ok() ? std::move(acl).value() : AclSet{};
}

TEST(Acl, GrantsExactlyWhatIsListed) {
    const AclSet acl = parse(
        "[orders_service]\n"
        "topic_publish = \"orders, orders-*\"\n"
        "topic_consume = \"payments\"\n"
        "group_consume = \"billing\"\n"
        "group_commit = \"billing\"\n"
        "cluster = \"status\"\n");
    const auto topic = [&](std::string_view name, Operation op) {
        return acl.allows("orders_service", ResourceKind::topic, name, op);
    };
    EXPECT_TRUE(topic("orders", publish));
    EXPECT_TRUE(topic("orders-eu", publish));
    EXPECT_FALSE(topic("orders.eu", publish));  // the prefix is "orders-"
    EXPECT_FALSE(topic("orders", consume));
    EXPECT_TRUE(topic("payments", consume));
    EXPECT_FALSE(topic("payments", publish));
    EXPECT_FALSE(topic("payments", remove));
    EXPECT_FALSE(topic("payments", create));

    EXPECT_TRUE(acl.allows("orders_service", ResourceKind::group, "billing", consume));
    EXPECT_TRUE(acl.allows("orders_service", ResourceKind::group, "billing", commit));
    EXPECT_FALSE(acl.allows("orders_service", ResourceKind::group, "billing-2", consume));

    EXPECT_TRUE(acl.allows("orders_service", ResourceKind::cluster, "", status));
    EXPECT_FALSE(acl.allows("orders_service", ResourceKind::cluster, "", list_topics));
}

TEST(Acl, DeniesEverythingToAnUnlistedPrincipal) {
    const AclSet acl = parse("[admin]\ntopic_create = \"*\"\ncluster = \"status, list_topics\"\n");
    EXPECT_FALSE(acl.allows("intruder", ResourceKind::topic, "orders", describe));
    EXPECT_FALSE(acl.allows("intruder", ResourceKind::cluster, "", status));
    EXPECT_FALSE(acl.grants_any("intruder", ResourceKind::topic, publish));
    EXPECT_TRUE(acl.allows("admin", ResourceKind::topic, "anything", create));
}

TEST(Acl, UsingAResourceImpliesDescribingIt) {
    const AclSet acl = parse(
        "[p]\ntopic_publish = \"logs-*\"\ntopic_delete = \"tmp\"\n"
        "group_commit = \"g\"\n");
    EXPECT_TRUE(acl.allows("p", ResourceKind::topic, "logs-a", describe));
    EXPECT_TRUE(acl.allows("p", ResourceKind::topic, "tmp", describe));
    EXPECT_FALSE(acl.allows("p", ResourceKind::topic, "other", describe));
    EXPECT_TRUE(acl.allows("p", ResourceKind::group, "g", describe));
    // Describing does not imply anything else.
    const AclSet viewer = parse("[v]\ntopic_describe = \"*\"\n");
    EXPECT_TRUE(viewer.allows("v", ResourceKind::topic, "x", describe));
    EXPECT_FALSE(viewer.allows("v", ResourceKind::topic, "x", consume));
}

TEST(Acl, GrantsAnyReportsWhetherAnOperationIsHeldAnywhere) {
    const AclSet acl = parse("[p]\ntopic_publish = \"orders\"\n");
    EXPECT_TRUE(acl.grants_any("p", ResourceKind::topic, publish));
    EXPECT_FALSE(acl.grants_any("p", ResourceKind::topic, consume));
}

TEST(Acl, RejectsMalformedFiles) {
    for (const std::string_view text : {
             "[p]\ntopic_write = \"orders\"\n",        // unknown key
             "[p]\ntopic_publish = \"\"\n",            // empty list
             "[p]\ntopic_publish = \"a,,b\"\n",        // empty item
             "[p]\ntopic_publish = \"or*ders\"\n",     // '*' only at the end
             "[p]\ntopic_publish = \"bad name\"\n",    // not a topic name
             "[p]\ncluster = \"status, shutdown\"\n",  // unknown cluster operation
             "topic_publish = \"orders\"\n",           // outside a section
         }) {
        EXPECT_EQ(AclSet::parse(text).code(), ErrorCode::invalid_argument) << text;
    }
}

}  // namespace
}  // namespace rivet::security
