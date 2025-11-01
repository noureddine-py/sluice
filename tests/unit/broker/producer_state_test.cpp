#include "broker/producer_state.hpp"

#include <gtest/gtest.h>

namespace rivet::broker {
namespace {

using namespace std::chrono_literals;

record::ProducerInfo p(std::uint64_t id, std::uint32_t seq, std::uint16_t epoch = 0) {
    return record::ProducerInfo{.producer_id = id, .producer_epoch = epoch, .base_sequence = seq};
}

const MonoTime t0 = MonoTime(std::chrono::hours(1));

TEST(ProducerState, NewProducerMustStartAtZero) {
    ProducerStateTable table;
    EXPECT_FALSE(table.check(p(7, 0), 3)->duplicate);
    EXPECT_EQ(table.check(p(7, 4), 3).code(), ErrorCode::unknown_producer);
}

TEST(ProducerState, NextSequenceAppendsAndRetriesAreDuplicates) {
    ProducerStateTable table;
    table.record(p(7, 0), 100, 3, t0);
    table.record(p(7, 1), 103, 2, t0);
    EXPECT_FALSE(table.check(p(7, 2), 1)->duplicate);
    const auto dup = table.check(p(7, 0), 3);
    ASSERT_TRUE(dup.ok());
    EXPECT_TRUE(dup->duplicate);
    EXPECT_EQ(dup->base_offset, 100U);
    EXPECT_EQ(dup->record_count, 3U);
    EXPECT_EQ(table.check(p(7, 1), 2)->base_offset, 103U);
}

TEST(ProducerState, GapsReusesAndStaleEpochsAreRejected) {
    ProducerStateTable table;
    table.record(p(7, 0, 2), 0, 1, t0);
    EXPECT_EQ(table.check(p(7, 3, 2), 1).code(), ErrorCode::invalid_argument) << "gap";
    EXPECT_EQ(table.check(p(7, 0, 2), 5).code(), ErrorCode::invalid_argument)
        << "same sequence, different batch";
    EXPECT_EQ(table.check(p(7, 1, 1), 1).code(), ErrorCode::fenced) << "older epoch";
    EXPECT_FALSE(table.check(p(7, 0, 3), 1)->duplicate) << "a newer epoch restarts at 0";
    EXPECT_EQ(table.check(p(7, 5, 3), 1).code(), ErrorCode::invalid_argument);
}

TEST(ProducerState, WindowIsBounded) {
    ProducerStateTable table(ProducerLimits{.window_batches = 2});
    for (std::uint32_t s = 0; s < 5; ++s) {
        table.record(p(1, s), s * 10, 1, t0);
    }
    EXPECT_TRUE(table.check(p(1, 4), 1)->duplicate);
    EXPECT_TRUE(table.check(p(1, 3), 1)->duplicate);
    EXPECT_EQ(table.check(p(1, 2), 1).code(), ErrorCode::unknown_producer)
        << "older than the window: the outcome cannot be determined";
}

TEST(ProducerState, LeastRecentlyUsedProducerIsEvictedAndIdleOnesExpire) {
    ProducerStateTable table(ProducerLimits{.max_producers = 2, .idle_expiry = 10s});
    table.record(p(1, 0), 0, 1, t0);
    table.record(p(2, 0), 1, 1, t0 + 1s);
    table.record(p(3, 0), 2, 1, t0 + 2s);  // evicts producer 1
    EXPECT_EQ(table.size(), 2U);
    EXPECT_EQ(table.check(p(1, 1), 1).code(), ErrorCode::unknown_producer);
    EXPECT_TRUE(table.check(p(3, 0), 1)->duplicate);
    EXPECT_EQ(table.expire(t0 + 11500ms), 1U) << "producer 2 idle for 10.5 s";
    EXPECT_EQ(table.size(), 1U);
}

TEST(ProducerState, RebuildReplaysRecoveredBatches) {
    ProducerStateTable table;
    const std::vector<storage::ProducerBatch> recovered{
        {.producer = p(9, 0), .base_offset = 50, .record_count = 2},
        {.producer = p(9, 1), .base_offset = 52, .record_count = 4},
    };
    table.rebuild(recovered, t0);
    EXPECT_EQ(table.check(p(9, 1), 4)->base_offset, 52U);
    EXPECT_FALSE(table.check(p(9, 2), 1)->duplicate);
}

}  // namespace
}  // namespace rivet::broker
