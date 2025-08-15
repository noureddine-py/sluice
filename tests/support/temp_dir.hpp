#pragma once

#include <filesystem>
#include <string>

namespace rivet::test {

// A unique scratch directory removed on destruction. Set RIVET_KEEP_TEST_DIRS=1
// to keep it for post-mortem inspection; its path is printed when kept.
class TempDir {
  public:
    explicit TempDir(const std::string& prefix = "rivet-test");
    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
    ~TempDir();

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }
    [[nodiscard]] std::filesystem::path operator/(const std::string& name) const {
        return path_ / name;
    }

  private:
    std::filesystem::path path_;
};

}  // namespace rivet::test
