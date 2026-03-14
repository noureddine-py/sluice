#pragma once

#include <cstdint>
#include <filesystem>

namespace rivet::test {

// Damages one byte of `file` in place by inverting it, so the content always
// changes whatever the byte held. Overwriting with a constant does not: a
// byte that depends on a wall-clock timestamp or a checksum sometimes
// already holds the constant, and the damage silently vanishes. Fails the
// current test (ADD_FAILURE) if the file is shorter than `position` + 1.
void flip_byte(const std::filesystem::path& file, std::uint64_t position);

}  // namespace rivet::test
