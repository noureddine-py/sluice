// Corpus replay driver for compilers without libFuzzer (GCC). Calls the
// target's LLVMFuzzerTestOneInput once for every file named on the command
// line and every regular file below every directory named. Arguments that
// start with '-' are libFuzzer options and are ignored, so one command line
// (`target -runs=0 corpus...`) replays a corpus with either build.

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string_view>
#include <vector>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size);

namespace {

namespace fs = std::filesystem;

std::vector<std::uint8_t> read_file(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

}  // namespace

int main(int argc, char** argv) {
    std::vector<fs::path> inputs;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg.starts_with('-')) {
            continue;
        }
        std::error_code ec;
        if (fs::is_directory(arg, ec)) {
            for (const auto& entry : fs::recursive_directory_iterator(arg)) {
                if (entry.is_regular_file()) {
                    inputs.push_back(entry.path());
                }
            }
        } else if (fs::is_regular_file(arg, ec)) {
            inputs.emplace_back(arg);
        } else {
            std::cerr << "replay: no such input: " << arg << '\n';
            return 2;
        }
    }
    if (inputs.empty()) {
        std::cerr << "replay: no inputs; pass corpus files or directories\n";
        return 2;
    }
    std::sort(inputs.begin(), inputs.end());
    for (const fs::path& path : inputs) {
        const std::vector<std::uint8_t> data = read_file(path);
        std::cerr << "replay: " << path.string() << " (" << data.size() << " bytes)\n";
        (void)LLVMFuzzerTestOneInput(data.data(), data.size());
    }
    std::cerr << "replay: " << inputs.size() << " inputs passed\n";
    return 0;
}
