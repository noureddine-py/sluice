#include "protocol/producer_messages.hpp"

#include <limits>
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

std::vector<Sample> valid_samples() {
    return {
        sample("request", InitProducerRequest{}),
        sample("response",
               InitProducerResponse{.producer_id = (7ULL << 32U) | 1U, .producer_epoch = 0}),
        sample("response at the bounds",
               InitProducerResponse{.producer_id = std::numeric_limits<std::uint64_t>::max(),
                                    .producer_epoch = std::numeric_limits<std::uint16_t>::max()}),
    };
}

TEST(ProducerMessages, RoundTrip) {
    test::expect_round_trips(valid_samples());
}

TEST(ProducerMessages, DecodingIsExact) {
    test::expect_exact_length(valid_samples());
}

TEST(ProducerMessages, ProducerIdZeroIsNeverIssued) {
    test::expect_rejected({sample("id 0", InitProducerResponse{.producer_id = 0})});
}

TEST(ProducerMessages, ResponseLayout) {
    Bytes body;
    ByteWriter w(body);
    InitProducerResponse{.producer_id = 0x0102030405060708ULL, .producer_epoch = 3}.encode(w);
    EXPECT_EQ(body, hex({0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0x03, 0x00}));
}

}  // namespace
}  // namespace rivet::protocol
