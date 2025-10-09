#include "message_samples.hpp"

#include <cstdint>
#include <limits>

#include <gtest/gtest.h>

#include "allocation_probe.hpp"

namespace rivet::protocol::test {

void expect_round_trips(const std::vector<Sample>& samples) {
    for (const Sample& s : samples) {
        SCOPED_TRACE(s.name);
        const Status valid = s.validate();
        if (!valid.ok()) {
            ADD_FAILURE() << "sample does not validate: " << valid.error().to_string();
            continue;
        }
        const Bytes body = s.encode();
        const Result<bool> same = s.decodes_to_sample(body);
        if (!same.ok()) {
            ADD_FAILURE() << "decode failed: " << same.error().to_string();
            continue;
        }
        EXPECT_TRUE(*same) << "decoded value differs from the sample";
    }
}

void expect_exact_length(const std::vector<Sample>& samples, std::size_t max_prefix_checked_size) {
    for (const Sample& s : samples) {
        SCOPED_TRACE(s.name);
        Bytes body = s.encode();
        if (body.size() <= max_prefix_checked_size) {
            for (std::size_t size = 0; size < body.size(); ++size) {
                EXPECT_EQ(s.decode(ByteSpan(body).first(size)).code(), ErrorCode::protocol_error)
                    << "prefix of " << size << " of " << body.size() << " bytes";
            }
        }
        body.push_back(std::byte{0});
        EXPECT_EQ(s.decode(body).code(), ErrorCode::protocol_error) << "one trailing byte";
    }
}

void expect_rejected(const std::vector<Sample>& samples) {
    for (const Sample& s : samples) {
        SCOPED_TRACE(s.name);
        EXPECT_EQ(s.validate().code(), ErrorCode::invalid_argument);
        EXPECT_EQ(s.decode(s.encode()).code(), ErrorCode::protocol_error);
    }
}

void expect_hostile_counts_rejected(const std::vector<Sample>& samples) {
    constexpr std::size_t kSmallAllocation = 512;
    const std::uint32_t hostile[] = {std::numeric_limits<std::uint32_t>::max(), 0x7FFFFFFF, 1000,
                                     2};
    for (const Sample& s : samples) {
        SCOPED_TRACE(s.name);
        Bytes body = s.encode();
        ASSERT_GE(body.size(), 4U);
        const std::size_t count_at = body.size() - 4;
        ByteReader trailing(ByteSpan(body).subspan(count_at));
        ASSERT_EQ(trailing.u32().value(), 0U) << "sample must end with an empty list";
        for (const std::uint32_t count : hostile) {
            ByteWriter(body).patch_u32(count_at, count);
            Status status;
            std::size_t largest = 0;
            {
                const LargestAllocation probe;
                status = s.decode(body);
                largest = probe.bytes();
            }
            EXPECT_EQ(status.code(), ErrorCode::protocol_error) << count;
            EXPECT_LE(largest, kSmallAllocation) << count;
        }
    }
}

}  // namespace rivet::protocol::test
