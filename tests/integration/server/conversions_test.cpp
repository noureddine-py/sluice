#include "server/conversions.hpp"

#include <chrono>
#include <cstdint>
#include <limits>

#include <gtest/gtest.h>

#include "server/access_control.hpp"
#include "server/server_config.hpp"

namespace rivet::server {
namespace {

using namespace std::chrono_literals;

TEST(Conversions, EnumsMapByMeaningNotByNumber) {
    // The wire numbers its enums from 1; storage numbers them from 0.
    EXPECT_EQ(to_wire(broker::AckLevel::durable), protocol::AckLevel::durable);
    EXPECT_EQ(to_wire(broker::AckLevel::written), protocol::AckLevel::written);
    EXPECT_EQ(to_wire(storage::PartitionState::healthy), protocol::PartitionState::healthy);
    EXPECT_EQ(to_wire(storage::PartitionState::failed), protocol::PartitionState::failed);
    EXPECT_EQ(to_broker(protocol::OffsetQuery::earliest), broker::OffsetQuery::earliest);
    EXPECT_EQ(to_broker(protocol::OffsetQuery::latest), broker::OffsetQuery::latest);
    EXPECT_EQ(to_broker(protocol::OffsetQuery::timestamp), broker::OffsetQuery::timestamp);
    for (const storage::Durability d :
         {storage::Durability::fsync, storage::Durability::os_buffered}) {
        EXPECT_EQ(to_storage(to_wire(d)), d);
    }
    EXPECT_EQ(to_wire(storage::Durability::os_buffered), protocol::Durability::os_buffered);
}

TEST(Conversions, AbsentOverridesKeepTheServerDefaults) {
    catalog::TopicConfig defaults;
    defaults.retention_ms = 1234;
    defaults.segment_bytes = 1U << 20U;
    EXPECT_EQ(to_catalog({}, defaults), defaults);
}

TEST(Conversions, OverridesReplaceDefaultsAndMinusOneMeansUnlimited) {
    catalog::TopicConfig defaults;
    defaults.retention_ms = 1234;
    defaults.retention_bytes = 99;
    const catalog::TopicConfig config =
        to_catalog(protocol::TopicConfigOverrides{.durability = protocol::Durability::os_buffered,
                                                  .retention_ms = protocol::kUnlimited,
                                                  .retention_bytes = protocol::kUnlimited,
                                                  .segment_bytes = 2U << 20U,
                                                  .segment_ms = 60'000,
                                                  .max_batch_bytes = 1U << 20U},
                   defaults);
    EXPECT_EQ(config.durability, storage::Durability::os_buffered);
    EXPECT_EQ(config.retention_ms, std::nullopt);
    EXPECT_EQ(config.retention_bytes, std::nullopt);
    EXPECT_EQ(config.segment_bytes, 2U << 20U);
    EXPECT_EQ(config.segment_ms, 60'000);
    EXPECT_EQ(config.max_batch_bytes, 1U << 20U);

    const catalog::TopicConfig bounded =
        to_catalog({.retention_ms = 5000, .retention_bytes = 7}, defaults);
    EXPECT_EQ(bounded.retention_ms, 5000);
    EXPECT_EQ(bounded.retention_bytes, 7U);
}

TEST(Conversions, EffectiveConfigReportsUnlimitedAsMinusOne) {
    catalog::TopicConfig config;
    config.retention_ms = std::nullopt;
    config.retention_bytes = std::nullopt;
    const Result<protocol::TopicConfig> wire = to_wire(config);
    ASSERT_TRUE(wire.ok());
    EXPECT_EQ(wire->retention_ms, protocol::kUnlimited);
    EXPECT_EQ(wire->retention_bytes, protocol::kUnlimited);
    EXPECT_TRUE(wire->validate().ok());

    config.retention_bytes = std::numeric_limits<std::uint64_t>::max();
    EXPECT_EQ(to_wire(config).code(), ErrorCode::internal);
}

TEST(Conversions, DescriptionsAndAssignmentsSatisfyTheWireRules) {
    broker::TopicDescription description;
    description.info.id = 9;
    description.info.name = "orders";
    description.info.partitions = 2;
    description.partitions = {
        {.index = 0, .offsets = {.log_start_offset = 0, .high_watermark = 5, .log_end_offset = 5}},
        {.index = 1,
         .offsets = {},
         .state = storage::PartitionState::failed,
         .failure_reason = "corrupt",
         .size_bytes = 64}};
    const Result<protocol::TopicDescription> wire = to_wire(description);
    ASSERT_TRUE(wire.ok());
    EXPECT_TRUE(wire->validate().ok()) << wire->validate().error().to_string();
    EXPECT_EQ(wire->partitions[1].state, protocol::PartitionState::failed);

    const consumer::JoinResult join{.member_id = "m",
                                    .generation = 7,
                                    .session_timeout = 30s,
                                    .assignment = {{.topic = "zeta", .partitions = {1}},
                                                   {.topic = "alpha", .partitions = {0}}}};
    const Result<protocol::JoinGroupResponse> joined = to_wire(join);
    ASSERT_TRUE(joined.ok());
    EXPECT_TRUE(joined->validate().ok());
    EXPECT_EQ(joined->assignment[0].topic, "alpha");
    EXPECT_EQ(joined->session_timeout_ms, 30'000U);

    const std::vector<protocol::CommittedOffset> committed =
        to_wire(std::vector<broker::CommittedEntry>{{.topic = "b", .partition = 0, .offset = 1},
                                                    {.topic = "a", .partition = 3, .offset = {}},
                                                    {.topic = "a", .partition = 1, .offset = 2}});
    const protocol::FetchCommittedOffsetsResponse response{.entries = committed};
    EXPECT_TRUE(response.validate().ok());
    EXPECT_EQ(committed[0].partition, 1U);
}

TEST(ServerConfig, DefaultsAreValidAndEachSettingIsChecked) {
    EXPECT_TRUE(ServerConfig{}.validate().ok());
    const auto with = [](auto mutate) {
        ServerConfig c;
        mutate(c);
        return c.validate().code();
    };
    EXPECT_EQ(with([](ServerConfig& c) { c.io_threads = 0; }), ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.max_connections = 0; }), ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.idle_timeout = 0ms; }), ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.max_in_flight_requests = 0; }),
              ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.max_payload_size = 1024; }),
              ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.max_payload_size = protocol::kMaxPayloadSize + 1; }),
              ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.max_outbound_bytes = 0; }), ErrorCode::invalid_argument);
    EXPECT_EQ(with([](ServerConfig& c) { c.topic_defaults.max_batch_bytes = 1; }),
              ErrorCode::invalid_argument);
}

TEST(AccessControl, TheOpenImplementationsAllowEverythingWithoutCredentials) {
    const NoAuthentication authenticator;
    EXPECT_FALSE(authenticator.required());
    EXPECT_EQ(authenticator.authenticate("token", as_bytes("secret")).code(),
              ErrorCode::unsupported);
    const AllowAll authorizer;
    EXPECT_TRUE(authorizer.allows(anonymous_principal(), security::ResourceKind::topic, "t",
                                  security::Operation::remove));
}

}  // namespace
}  // namespace rivet::server
