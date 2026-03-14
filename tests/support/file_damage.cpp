#include "support/file_damage.hpp"

#include <fstream>
#include <system_error>

#include <gtest/gtest.h>

namespace rivet::test {

void flip_byte(const std::filesystem::path& file, std::uint64_t position) {
    std::error_code ec;
    const auto size = std::filesystem::file_size(file, ec);
    if (ec || position >= size) {
        ADD_FAILURE() << "cannot damage byte " << position << " of " << file << ": "
                      << (ec ? ec.message() : "the file has " + std::to_string(size) + " bytes");
        return;
    }
    std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
    f.seekg(static_cast<std::streamoff>(position));
    char c = 0;
    f.get(c);
    f.seekp(static_cast<std::streamoff>(position));
    f.put(static_cast<char>(~c));
    f.flush();
    if (!f) {
        ADD_FAILURE() << "cannot damage byte " << position << " of " << file;
    }
}

}  // namespace rivet::test
