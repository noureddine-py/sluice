// Acceptance scenario 11 (spec section 17): a failed synchronisation does not
// produce a false durable acknowledgement, shown against the real rivetd.
//
// rivetd runs with tests/system/support/sync_failure_shim.cpp preloaded,
// which makes fsync and fdatasync fail with EIO for one partition's
// directory once the test arms it. The delivery contract (section 9) says
// what must follow: the publish whose sync failed is not acknowledged, the
// partition fails rather than retrying the sync and pretending, other
// partitions carry on, and every record acknowledged before the failure is
// still there after a restart.
//
// Not run under ASan or TSan: their runtimes must come first in the
// process, and a preloaded library comes before them.

#include <csignal>
#include <format>
#include <fstream>
#include <map>
#include <set>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "system/system_fixture.hpp"

#if defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define RIVET_TEST_SANITIZED 1
#endif
#endif
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define RIVET_TEST_SANITIZED 1
#endif

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using ::testing::AnyOf;
using ::testing::HasSubstr;

TEST_F(SystemTest, AFailedSyncFailsThePartitionWithoutADurableAcknowledgement) {
#ifdef RIVET_TEST_SANITIZED
    GTEST_SKIP() << "the sync-failure shim is preloaded, and ASan and TSan runtimes must be "
                    "loaded first";
#endif
    const fs::path trigger = tmp_ / "fail-syncs";
    auto rivetd = start({.environment = {{"LD_PRELOAD", RIVET_SYNC_FAILURE_SHIM},
                                         {"RIVET_SYNC_FAILURE_TRIGGER", trigger.string()}}});
    ASSERT_NE(rivetd, nullptr);
    auto client = connect(rivetd->port());
    ASSERT_TRUE(client.ok()) << client.error().to_string();
    const auto durable = client->create_topic("durable", 1);
    ASSERT_TRUE(durable.ok());
    ASSERT_TRUE(client->create_topic("bystander", 1).ok());

    // Before the failure: acknowledged durable, each at its offset.
    std::map<std::uint64_t, std::string> acknowledged;
    for (int b = 0; b < 20; ++b) {
        const std::string value = std::format("before-{}", b);
        const auto ack = publish(*client, "durable", 0, {value});
        ASSERT_TRUE(ack.ok()) << ack.error().to_string();
        ASSERT_EQ(ack->ack_level, AckLevel::durable);
        acknowledged[ack->base_offset] = value;
    }

    // Arm the shim for the partition's directory only.
    const fs::path partition =
        fs::canonical(data_) / "topics" / std::to_string(durable->topic_id) / "0";
    std::ofstream(trigger) << partition.string();

    // The publish whose sync fails is not acknowledged; the server says
    // storage_failure, which the SDK reports as an unknown outcome because
    // the batch may be on disk without being durable.
    std::set<std::string> in_doubt{"during-0"};  // published, outcome unknown
    const auto failed = publish(*client, "durable", 0, {"during-0"});
    ASSERT_FALSE(failed.ok()) << "acknowledged at offset " << failed->base_offset;
    EXPECT_EQ(failed.code(), ErrorCode::outcome_unknown);
    EXPECT_THAT(failed.error().message(), HasSubstr("storage_failure"));
    EXPECT_THAT(rivetd->stderr_text(),
                HasSubstr("rivet-sync-failure-shim: failing fdatasync of " + partition.string()));
    // The partition has failed: nothing more is accepted, nothing retried.
    for (int b = 1; b < 5; ++b) {
        const std::string value = std::format("during-{}", b);
        const auto later = publish(*client, "durable", 0, {value});
        ASSERT_FALSE(later.ok()) << "acknowledged at offset " << later->base_offset;
        EXPECT_THAT(later.code(),
                    AnyOf(ErrorCode::partition_unavailable, ErrorCode::outcome_unknown));
        if (later.code() == ErrorCode::outcome_unknown) {
            in_doubt.insert(value);
        }
    }
    const HttpResponse ready = http_get(rivetd->metrics_port(), "/readyz");
    EXPECT_EQ(ready.status, 503);
    EXPECT_THAT(ready.body, HasSubstr("partition durable/0 failed"));
    EXPECT_THAT(http_get(rivetd->metrics_port(), "/metrics").body,
                HasSubstr("rivet_topic_failed_partitions{topic=\"durable\"} 1"));

    // Other partitions sync on another directory and carry on.
    const auto other = publish(*client, "bystander", 0, {"unaffected"});
    ASSERT_TRUE(other.ok()) << other.error().to_string();
    EXPECT_EQ(other->ack_level, AckLevel::durable);

    // Restart without the shim: every acknowledged record is there, at its
    // offset. Batches whose outcome was unknown may or may not be; nothing
    // else is.
    client->close();
    ASSERT_EQ(rivetd->stop(SIGKILL), (ExitStatus{.exited = false, .signal = SIGKILL}));
    fs::remove(trigger);
    rivetd = start({.create_data_dir = false});
    ASSERT_NE(rivetd, nullptr);
    auto reader = connect(rivetd->port());
    ASSERT_TRUE(reader.ok()) << reader.error().to_string();
    const auto records = read_all(*reader, "durable", 0);
    ASSERT_TRUE(records.ok()) << records.error().to_string();
    ASSERT_GE(records->size(), acknowledged.size());
    for (const auto& [offset, value] : acknowledged) {
        ASSERT_LT(offset, records->size());
        EXPECT_EQ((*records)[offset].value, value) << "offset " << offset;
    }
    for (std::size_t i = acknowledged.size(); i < records->size(); ++i) {
        EXPECT_TRUE(in_doubt.contains((*records)[i].value))
            << "offset " << i << " holds \"" << (*records)[i].value
            << "\", which was never published or was refused";
    }
    EXPECT_LE(records->size(), acknowledged.size() + in_doubt.size());
    EXPECT_TRUE(publish(*reader, "durable", 0, {"after"}).ok()) << "the partition serves again";
}

}  // namespace
}  // namespace rivet::test
