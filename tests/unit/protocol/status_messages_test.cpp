#include "protocol/status_messages.hpp"

#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"
#include "message_samples.hpp"

namespace rivet::protocol {
namespace {

using test::hex;
using test::sample;
using test::Sample;

ServerStatusResponse ready_status() {
    return {.server_version = "rivetd 0.1.0",
            .incarnation = 7,
            .uptime_ms = 123'456,
            .ready = true,
            .not_ready_reasons = {}};
}

ServerStatusResponse not_ready_status(std::vector<std::string> reasons) {
    return {.server_version = "rivetd 0.1.0",
            .incarnation = 7,
            .uptime_ms = 1,
            .ready = false,
            .not_ready_reasons = std::move(reasons)};
}

std::vector<Sample> valid_samples() {
    return {
        sample("request", ServerStatusRequest{}),
        sample("ready", ready_status()),
        sample("not ready", not_ready_status({"partition orders/3 failed: corrupt batch at 4096",
                                              "metadata journal sync failed"})),
    };
}

test::LimitTable limits() {
    test::LimitTable table;
    table.add("server_version", kMaxServerVersionSize, [](std::size_t n) {
        ServerStatusResponse m = ready_status();
        m.server_version = std::string(n, 'v');
        return m;
    });
    table.add("not-ready reasons", kMaxNotReadyReasons, [](std::size_t n) {
        return not_ready_status(std::vector<std::string>(n, "reason"));
    });
    table.add("not-ready reason size", kMaxNotReadyReasonSize,
              [](std::size_t n) { return not_ready_status({std::string(n, 'r')}); });
    return table;
}

TEST(ServerStatusMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
    test::expect_round_trips(limits().at_limit);
}

TEST(ServerStatusMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
}

TEST(ServerStatusMessages, EveryLimitAdmitsExactlyItsValue) {
    test::expect_rejected(limits().over_limit);
}

TEST(ServerStatusMessages, ReadinessAndReasonsMustAgree) {
    ServerStatusResponse ready_with_reason = ready_status();
    ready_with_reason.not_ready_reasons = {"why"};
    test::expect_rejected({
        sample("ready with a reason", ready_with_reason),
        sample("not ready without a reason", not_ready_status({})),
    });
}

TEST(ServerStatusMessages, HostileReasonCountsAreRejectedWithoutAllocating) {
    test::expect_hostile_counts_rejected({sample("ready", ready_status())});
}

TEST(ServerStatusMessages, ResponseLayout) {
    Bytes body;
    ByteWriter w(body);
    const ServerStatusResponse status{.server_version = "v",
                                      .incarnation = 2,
                                      .uptime_ms = 3,
                                      .ready = false,
                                      .not_ready_reasons = {"x"}};
    status.encode(w);
    EXPECT_EQ(body, hex({0x01, 0x00, 'v',                                 // server_version
                         0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  // incarnation
                         0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,  // uptime_ms
                         0x00,                                            // ready
                         0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 'x'}));      // reasons
}

}  // namespace
}  // namespace rivet::protocol
