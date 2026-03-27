#pragma once

// What a benchmark result depends on besides the workload: the build, the
// machine and the storage under the data directory, recorded with every run;
// and /proc sampling of the server's memory and CPU.

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

#include "operations/json_writer.hpp"

namespace rivet::bench {

// Writes {"build": {...}, "machine": {...}, "storage": {...}} members into
// the current object. `data_dir` locates the storage described.
void write_environment(operations::JsonWriter& w, const std::filesystem::path& data_dir);

// The UTC time now, ISO 8601.
[[nodiscard]] std::string utc_now();

// The 1, 5 and 15 minute load averages from /proc/loadavg, e.g. "0.52 0.61
// 0.70": other work on the machine shows up here.
[[nodiscard]] std::string load_average();

// Writes `key`: {"cpu": ..., "memory": ..., "io": ...}, each the "some" line
// of /proc/pressure/<resource> ("avg10=0.00 avg60=1.25 avg300=0.80
// total=..."): the share of recent time in which some task waited for that
// resource. Contention that load averages blur (memory reclaim, I/O
// queues) shows up here. Empty strings where the kernel has no PSI.
void write_pressure(operations::JsonWriter& w, std::string_view key);

// One reading of a process's resource use from /proc/<pid>.
struct ProcessSample {
    std::uint64_t rss_kib = 0;       // VmRSS
    std::uint64_t peak_rss_kib = 0;  // VmHWM
    double cpu_seconds = 0;          // user + system since the process started
};

[[nodiscard]] std::optional<ProcessSample> sample_process(int pid);

}  // namespace rivet::bench
