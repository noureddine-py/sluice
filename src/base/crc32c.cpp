#include "base/crc32c.hpp"

#include <array>
#include <cstring>

#if defined(__x86_64__)
#include <nmmintrin.h>
#endif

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

#if defined(__x86_64__)
// One dependency chain of 8-byte CRC32 instructions: about six times the
// table-driven rate on current x86 cores, with no tables. The 8-byte load is a
// byte copy into an integer; x86 is little-endian, so the instruction
// consumes the bytes in memory order as CRC-32C requires.
__attribute__((target("sse4.2"))) std::uint32_t crc32c_hardware(std::uint32_t crc,
                                                                ByteSpan data) noexcept {
    std::uint64_t c = ~crc;
    const std::byte* p = data.data();
    std::size_t n = data.size();
    while (n >= 8) {
        std::uint64_t word = 0;
        std::memcpy(&word, p, sizeof(word));
        c = _mm_crc32_u64(c, word);
        p += 8;
        n -= 8;
    }
    auto c32 = static_cast<std::uint32_t>(c);
    while (n > 0) {
        c32 = _mm_crc32_u8(c32, std::to_integer<unsigned char>(*p));
        ++p;
        --n;
    }
    return ~c32;
}

bool detect_hardware() noexcept {
    __builtin_cpu_init();
    return __builtin_cpu_supports("sse4.2") != 0;
}
#endif

}  // namespace

namespace detail {

std::uint32_t crc32c_extend_portable(std::uint32_t crc, ByteSpan data) noexcept {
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

bool crc32c_hardware_accelerated() noexcept {
#if defined(__x86_64__)
    static const bool available = detect_hardware();
    return available;
#else
    return false;
#endif
}

}  // namespace detail

std::uint32_t crc32c_extend(std::uint32_t crc, ByteSpan data) noexcept {
#if defined(__x86_64__)
    if (detail::crc32c_hardware_accelerated()) {
        return crc32c_hardware(crc, data);
    }
#endif
    return detail::crc32c_extend_portable(crc, data);
}

std::uint32_t crc32c(ByteSpan data) noexcept {
    return crc32c_extend(0, data);
}

}  // namespace rivet
