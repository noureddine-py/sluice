#include "environment.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <format>
#include <fstream>
#include <sstream>
#include <sys/statfs.h>
#include <sys/utsname.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "build_commit.hpp"
#include "build_config.hpp"

namespace rivet::bench {
namespace {

namespace fs = std::filesystem;

std::string read_first_line(const fs::path& path) {
    std::ifstream in(path);
    std::string line;
    std::getline(in, line);
    line.erase(line.find_last_not_of(" \t") + 1);  // sysfs pads some values
    return line;
}

// The value after "key:" (or "key=") on the first line starting with key.
std::string field(const fs::path& path, std::string_view key) {
    std::ifstream in(path);
    for (std::string line; std::getline(in, line);) {
        if (line.starts_with(key)) {
            const auto sep = line.find_first_of(":=", key.size());
            if (sep == std::string::npos) {
                continue;
            }
            std::string v = line.substr(sep + 1);
            v.erase(0, v.find_first_not_of(" \t\""));
            v.erase(v.find_last_not_of(" \t\"") + 1);
            return v;
        }
    }
    return {};
}

std::string filesystem_type(const fs::path& path) {
    struct statfs st {};
    if (::statfs(path.c_str(), &st) != 0) {
        return "unknown";
    }
    switch (static_cast<unsigned long>(st.f_type)) {
        case 0xEF53UL:
            return "ext4";
        case 0x58465342UL:
            return "xfs";
        case 0x9123683EUL:
            return "btrfs";
        case 0x01021994UL:
            return "tmpfs";
        default:
            return std::format("0x{:x}", static_cast<unsigned long>(st.f_type));
    }
}

// The device behind the mount holding `path`, from /proc/self/mountinfo:
// the longest mount point that is a prefix of the path wins.
std::string mount_source(const fs::path& path) {
    std::error_code ec;
    const std::string target = fs::weakly_canonical(path, ec).string();
    std::ifstream in("/proc/self/mountinfo");
    std::string best_point;
    std::string best_source;
    for (std::string line; std::getline(in, line);) {
        std::istringstream fields(line);
        std::vector<std::string> f;
        for (std::string x; fields >> x;) {
            f.push_back(x);
        }
        const auto dash = std::find(f.begin(), f.end(), "-");
        if (f.size() < 5 || dash == f.end() || std::distance(dash, f.end()) < 3) {
            continue;
        }
        const std::string& point = f[4];
        const bool prefix = target == point || point == "/"
                            || (target.starts_with(point) && target[point.size()] == '/');
        if (prefix && point.size() >= best_point.size()) {
            best_point = point;
            best_source = *(dash + 2);
        }
    }
    return best_source;
}

// "nvme0n1p3" -> "nvme0n1"; "sda2" -> "sda".
std::string whole_disk(std::string name) {
    if (name.starts_with("nvme") && name.find('p') != std::string::npos) {
        return name.substr(0, name.rfind('p'));
    }
    while (!name.empty() && std::isdigit(static_cast<unsigned char>(name.back())) != 0) {
        name.pop_back();
    }
    return name;
}

}  // namespace

std::string utc_now() {
    return std::format("{:%Y-%m-%dT%H:%M:%SZ}",
                       std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()));
}

std::string load_average() {
    const std::string line = read_first_line("/proc/loadavg");
    std::size_t end = 0;
    for (int fields = 0; fields < 3 && end != std::string::npos; ++fields) {
        end = line.find(' ', end == 0 ? 0 : end + 1);
    }
    return line.substr(0, end);
}

void write_pressure(operations::JsonWriter& w, std::string_view key) {
    w.key(key).begin_object();
    for (const char* resource : {"cpu", "memory", "io"}) {
        std::string line = read_first_line(fs::path("/proc/pressure") / resource);
        if (line.starts_with("some ")) {
            line.erase(0, 5);
        }
        w.key(resource).string(line);
    }
    w.end_object();
}

void write_environment(operations::JsonWriter& w, const fs::path& data_dir) {
    w.key("build").begin_object();
    w.key("commit").string(kBuildCommit);
    w.key("commit_dirty").boolean(kBuildDirty);
    w.key("build_type").string(kBuildType);
    w.key("compiler").string(kBuildCompiler);
    w.key("cxx_flags").string(kBuildFlags);
    w.key("sanitizer").string(kBuildSanitizer);
    w.end_object();

    utsname uts{};
    (void)::uname(&uts);
    w.key("machine").begin_object();
    w.key("cpu_model").string(field("/proc/cpuinfo", "model name"));
    w.key("logical_cpus").number(std::uint64_t{std::thread::hardware_concurrency()});
    w.key("cpu_governor")
        .string(read_first_line("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"));
    w.key("memory_total").string(field("/proc/meminfo", "MemTotal"));
    w.key("kernel").string(std::format("{} {} {}", uts.sysname, uts.release, uts.machine));
    w.key("os").string(field("/etc/os-release", "PRETTY_NAME"));
    w.key("load_average_at_start").string(load_average());
    write_pressure(w, "pressure_at_start");
    w.end_object();

    if (data_dir.empty()) {
        w.key("storage").begin_object();
        w.key("note").string("external server: pass --data-dir to describe its storage");
        w.end_object();
        return;
    }
    const std::string source = mount_source(data_dir);
    const std::string disk =
        source.starts_with("/dev/") ? whole_disk(fs::path(source).filename().string()) : "";
    w.key("storage").begin_object();
    w.key("data_dir").string(data_dir.string());
    w.key("filesystem").string(filesystem_type(data_dir));
    w.key("device").string(source);
    w.key("device_model")
        .string(disk.empty() ? "" : read_first_line("/sys/block/" + disk + "/device/model"));
    w.key("rotational")
        .string(disk.empty() ? "" : read_first_line("/sys/block/" + disk + "/queue/rotational"));
    w.end_object();
}

std::optional<ProcessSample> sample_process(int pid) {
    const fs::path proc = fs::path("/proc") / std::to_string(pid);
    ProcessSample s;
    const std::string rss = field(proc / "status", "VmRSS");
    const std::string hwm = field(proc / "status", "VmHWM");
    if (rss.empty()) {
        return std::nullopt;
    }
    s.rss_kib = std::stoull(rss);
    s.peak_rss_kib = hwm.empty() ? 0 : std::stoull(hwm);
    // /proc/<pid>/stat: fields 14 and 15 are utime and stime in clock ticks;
    // the command name (field 2) may contain spaces, so count from its ')'.
    const std::string stat = read_first_line(proc / "stat");
    std::istringstream after(stat.substr(stat.rfind(')') + 2));
    std::vector<std::string> f;
    for (std::string x; after >> x;) {
        f.push_back(x);
    }
    if (f.size() > 12) {
        const double ticks = static_cast<double>(::sysconf(_SC_CLK_TCK));
        s.cpu_seconds = (std::stod(f[11]) + std::stod(f[12])) / ticks;
    }
    return s;
}

}  // namespace rivet::bench
