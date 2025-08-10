#include "base/checked.hpp"

#include <cstdint>
#include <limits>

#include <gtest/gtest.h>

namespace rivet {
namespace {

TEST(Checked, AddDetectsUnsignedAndSignedOverflow) {
    constexpr auto kMax64 = std::numeric_limits<std::uint64_t>::max();
    EXPECT_EQ(checked_add<std::uint64_t>(kMax64 - 1, 1), kMax64);
    EXPECT_FALSE(checked_add<std::uint64_t>(kMax64, 1).has_value());
    EXPECT_FALSE(checked_add<std::int32_t>(std::numeric_limits<std::int32_t>::max(), 1));
    EXPECT_EQ(checked_add<std::int32_t>(-5, 3), -2);
}

TEST(Checked, SubAndMul) {
    EXPECT_FALSE(checked_sub<std::uint32_t>(1, 2).has_value());
    EXPECT_EQ(checked_sub<std::uint32_t>(5, 2), 3U);
    EXPECT_FALSE(checked_mul<std::uint32_t>(0x10000U, 0x10000U).has_value());
    EXPECT_EQ(checked_mul<std::uint64_t>(0x10000U, 0x10000U), 0x100000000ULL);
}

TEST(Checked, CastRejectsTruncationAndSignChange) {
    EXPECT_EQ(checked_cast<std::uint32_t>(std::uint64_t{0xFFFFFFFF}), 0xFFFFFFFFU);
    EXPECT_FALSE(checked_cast<std::uint32_t>(std::uint64_t{0x100000000}).has_value());
    EXPECT_FALSE(checked_cast<std::uint64_t>(std::int64_t{-1}).has_value());
    EXPECT_FALSE(checked_cast<std::int64_t>(std::numeric_limits<std::uint64_t>::max()));
    EXPECT_EQ(checked_cast<std::size_t>(std::int64_t{42}), 42U);
}

static_assert(checked_add<std::uint8_t>(200, 55) == std::uint8_t{255});
static_assert(!checked_add<std::uint8_t>(200, 56).has_value());

}  // namespace
}  // namespace rivet
