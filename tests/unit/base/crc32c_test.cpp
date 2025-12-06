#include "base/crc32c.hpp"

#include <array>
#include <random>

#include <gtest/gtest.h>

namespace rivet {
namespace {

// Test vectors from RFC 3720, appendix B.4, and the common "123456789" check.
TEST(Crc32c, MatchesPublishedVectors) {
    EXPECT_EQ(crc32c(as_bytes("123456789")), 0xE3069283U);

    std::array<std::byte, 32> buf{};
    EXPECT_EQ(crc32c(buf), 0x8A9136AAU);

    buf.fill(std::byte{0xFF});
    EXPECT_EQ(crc32c(buf), 0x62A8AB43U);

    for (std::size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<std::byte>(i);
    }
    EXPECT_EQ(crc32c(buf), 0x46DD794EU);

    for (std::size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<std::byte>(31 - i);
    }
    EXPECT_EQ(crc32c(buf), 0x113FDB5CU);
}

TEST(Crc32c, EmptyInputIsZero) {
    EXPECT_EQ(crc32c(ByteSpan{}), 0U);
}

// The slicing-by-8 fast path and the byte tail must agree for every split.
TEST(Crc32c, ExtendIsEquivalentToOneShotForEverySplit) {
    std::mt19937 rng(20261115);  // fixed seed: deterministic
    Bytes data(257);
    for (auto& b : data) {
        b = static_cast<std::byte>(rng() & 0xFFU);
    }
    const std::uint32_t whole = crc32c(data);
    for (std::size_t split = 0; split <= data.size(); ++split) {
        const ByteSpan view(data);
        const std::uint32_t partial = crc32c(view.first(split));
        EXPECT_EQ(crc32c_extend(partial, view.subspan(split)), whole) << "split=" << split;
    }
}

// Whichever path crc32c_extend takes on this machine, it must agree with the
// portable implementation for every length, alignment and seed.
TEST(Crc32c, DispatchedPathMatchesPortableForEveryLengthAndAlignment) {
    std::mt19937 rng(7);
    Bytes data(600);
    for (auto& b : data) {
        b = static_cast<std::byte>(rng() & 0xFFU);
    }
    for (std::size_t align = 0; align < 8; ++align) {
        for (std::size_t len = 0; len + align <= 520; ++len) {
            const ByteSpan view = ByteSpan(data).subspan(align, len);
            const std::uint32_t seed = static_cast<std::uint32_t>(rng());
            ASSERT_EQ(crc32c_extend(seed, view), detail::crc32c_extend_portable(seed, view))
                << "align " << align << " len " << len;
        }
    }
    RecordProperty("hardware_crc32c", detail::crc32c_hardware_accelerated() ? "yes" : "no");
}

TEST(Crc32c, DetectsSingleBitFlip) {
    Bytes data = to_bytes("a record payload that will be corrupted");
    const std::uint32_t before = crc32c(data);
    data[10] ^= std::byte{0x04};
    EXPECT_NE(crc32c(data), before);
}

}  // namespace
}  // namespace rivet
