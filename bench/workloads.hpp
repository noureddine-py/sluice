#pragma once

// The rivet-bench workloads (docs/benchmarks/methodology.md). Each runs its
// cases against a target server and writes them as a JSON array, plus a few
// summary lines for people.

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <sys/types.h>
#include <vector>

#include <rivet/client.hpp>

#include "operations/json_writer.hpp"

namespace rivet::bench {

enum class LoadModel : std::uint8_t {
    closed,  // each worker issues its next request when the previous one completes
    open,    // requests arrive on a seeded Poisson schedule, whether or not earlier ones finished
};

struct Target {
    ClientOptions client;
    std::optional<pid_t> pid{};                   // sampled for RSS and CPU when known
    std::optional<std::uint16_t> metrics_port{};  // scraped when known
};

struct Timing {
    std::chrono::milliseconds warmup{2'000};
    std::chrono::milliseconds duration{10'000};
    int repetitions = 3;
    std::uint64_t seed = 1;
};

struct Report {
    operations::JsonWriter* json;  // positioned inside an array: one object per case
    std::string* summary;
};

struct PublishParams {
    std::vector<std::size_t> payload_bytes{100, 1'000, 10'000};
    std::vector<std::uint32_t> batch_records{1, 10, 100};
    std::uint32_t producers = 1;  // connections
    std::uint32_t in_flight = 1;  // concurrent requests per connection
    std::uint32_t partitions = 1;
    Durability durability = Durability::fsync;
    LoadModel model = LoadModel::closed;
    double rate = 0;  // batches per second (open loop)
};
[[nodiscard]] Status run_publish(const Target& target, const Timing& timing,
                                 const PublishParams& params, const Report& report);

struct FetchParams {
    std::size_t payload_bytes = 1'000;
    std::uint64_t records = 200'000;  // preloaded, across partitions
    std::uint32_t partitions = 4;
    std::uint32_t consumers = 4;
    std::uint32_t fetch_bytes = 1U << 20U;
};
[[nodiscard]] Status run_fetch(const Target& target, const Timing& timing,
                               const FetchParams& params, const Report& report);

struct EndToEndParams {
    std::size_t payload_bytes = 100;
    double rate = 2'000;  // records per second, open loop
    std::uint32_t partitions = 1;
    Durability durability = Durability::fsync;
    std::chrono::milliseconds linger{1};
};
[[nodiscard]] Status run_end_to_end(const Target& target, const Timing& timing,
                                    const EndToEndParams& params, const Report& report);

struct SlowConsumerParams {
    std::size_t payload_bytes = 1'000;
    std::uint32_t producers = 2;
    double consume_rate = 2'000;  // records per second
    std::uint32_t fetch_bytes = 64U << 10U;
    // Connections that pipeline fetches and never read (stalled_reader.hpp),
    // opened once the warm-up is over.
    std::uint32_t stalled_readers = 2;
    std::uint32_t stalled_requests = 64;  // per stalled reader
    std::uint32_t stalled_fetch_bytes = 1U << 20U;
};
[[nodiscard]] Status run_slow_consumer(const Target& target, const Timing& timing,
                                       const SlowConsumerParams& params, const Report& report);

struct RetentionParams {
    std::size_t payload_bytes = 1'000;
    std::uint64_t segment_bytes = 1U << 20U;
    std::uint64_t retention_bytes = 4U << 20U;
    std::uint32_t producers = 1;
    std::uint32_t readers = 2;
};
[[nodiscard]] Status run_retention(const Target& target, const Timing& timing,
                                   const RetentionParams& params, const Report& report);

// How each measured startup is preceded.
enum class StopMode : std::uint8_t {
    clean,  // SIGTERM: rivetd closes its partitions and writes their checkpoints
    kill,   // SIGKILL after the checkpoint settles and a tail is appended past it
};

// Recovery needs to start rivetd itself on prepared data directories.
struct RecoveryParams {
    std::vector<std::uint64_t> log_mib{0, 64, 256};
    std::uint64_t segment_mib = 64;
    StopMode stop = StopMode::clean;
    Durability durability = Durability::os_buffered;
    // storage.recovery_checkpoint_bytes for rivetd; rivetd's default when
    // empty, 0 disables checkpoints.
    std::optional<std::uint64_t> checkpoint_bytes{};
    // Kill: bytes of records appended after the checkpoint settled, just
    // before the SIGKILL.
    std::uint64_t tail_kib = 1024;
    // Delete every *.idx before each start, so sealed segments are rebuilt.
    bool rebuild_indexes = false;
    std::filesystem::path rivetd;
    std::filesystem::path work_dir;
};
[[nodiscard]] Status run_recovery(const Timing& timing, const RecoveryParams& params,
                                  const Report& report);

}  // namespace rivet::bench
