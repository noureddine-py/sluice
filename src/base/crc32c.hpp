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
[[nodiscard]] std::uint32_t crc32c_extend(std::uint32_t crc, ByteSpan data) noexcept;

}  // namespace rivet
