#include "support/temp_dir.hpp"

#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <system_error>
#include <unistd.h>
#include <vector>

namespace rivet::test {

TempDir::TempDir(const std::string& prefix) {
    const std::string pattern =
        (std::filesystem::temp_directory_path() / (prefix + "-XXXXXX")).string();
    std::vector<char> buf(pattern.begin(), pattern.end());
    buf.push_back('\0');
    if (::mkdtemp(buf.data()) == nullptr) {
        throw std::system_error(errno, std::generic_category(), "mkdtemp " + pattern);
    }
    path_ = buf.data();
}

TempDir::~TempDir() {
    const char* keep = std::getenv("RIVET_KEEP_TEST_DIRS");
    if (keep != nullptr && keep[0] == '1') {
        std::fprintf(stderr, "keeping test directory %s\n", path_.c_str());
        return;
    }
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
}

}  // namespace rivet::test
