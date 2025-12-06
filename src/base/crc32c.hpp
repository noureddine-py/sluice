#pragma once

// CRC-32C (Castagnoli, reflected polynomial 0x82F63B78) as used by iSCSI,
// ext4 metadata and many log formats.
//
// Purpose in Rivet: detect accidental corruption of stored and transmitted
// batches and metadata records. A CRC is not a cryptographic integrity check
// and offers no protection against deliberate modification.

#include <cstdint>

#include "base/bytes.hpp"

namespace rivet {

[[nodiscard]] std::uint32_t crc32c(ByteSpan data) noexcept;

// Continues a checksum: crc32c_extend(crc32c(a), b) == crc32c(a ++ b).
// Uses the SSE4.2 CRC32 instruction when the CPU has it (detected once at
// runtime), and the portable implementation otherwise.
[[nodiscard]] std::uint32_t crc32c_extend(std::uint32_t crc, ByteSpan data) noexcept;

namespace detail {
// The table-driven implementation, always available. Exposed so tests can
// check the hardware path against it.
[[nodiscard]] std::uint32_t crc32c_extend_portable(std::uint32_t crc, ByteSpan data) noexcept;
// True if crc32c_extend uses the hardware instruction on this machine.
[[nodiscard]] bool crc32c_hardware_accelerated() noexcept;
}  // namespace detail

}  // namespace rivet
