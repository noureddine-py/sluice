#include "base/crc32c.hpp"

#include <array>

namespace rivet {
namespace {

constexpr std::uint32_t kPolynomial = 0x82F63B78U;

using Tables = std::array<std::array<std::uint32_t, 256>, 8>;

// Slicing-by-8 tables: table[k][b] is the CRC contribution of byte b when it is
// followed by k zero bytes. Generated at compile time.
constexpr Tables make_tables() {
    Tables t{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1U) != 0 ? (c >> 1U) ^ kPolynomial : c >> 1U;
        }
        t[0][i] = c;
    }
    for (std::uint32_t i = 0; i < 256; ++i) {
        for (std::size_t s = 1; s < 8; ++s) {
            const std::uint32_t prev = t[s - 1][i];
            t[s][i] = (prev >> 8U) ^ t[0][prev & 0xFFU];
        }
    }
    return t;
}

constexpr Tables kTables = make_tables();

}  // namespace

std::uint32_t crc32c_extend(std::uint32_t crc, ByteSpan data) noexcept {
    std::uint32_t c = ~crc;
    const std::byte* p = data.data();
    std::size_t n = data.size();
    while (n >= 8) {
        const std::uint32_t lo = load_u32le(p) ^ c;
        const std::uint32_t hi = load_u32le(p + 4);
        c = kTables[7][lo & 0xFFU] ^ kTables[6][(lo >> 8U) & 0xFFU]
            ^ kTables[5][(lo >> 16U) & 0xFFU] ^ kTables[4][lo >> 24U] ^ kTables[3][hi & 0xFFU]
            ^ kTables[2][(hi >> 8U) & 0xFFU] ^ kTables[1][(hi >> 16U) & 0xFFU]
            ^ kTables[0][hi >> 24U];
        p += 8;
        n -= 8;
    }
    while (n > 0) {
        c = kTables[0][(c ^ std::to_integer<std::uint32_t>(*p)) & 0xFFU] ^ (c >> 8U);
        ++p;
        --n;
    }
    return ~c;
}

std::uint32_t crc32c(ByteSpan data) noexcept {
    return crc32c_extend(0, data);
}

}  // namespace rivet
