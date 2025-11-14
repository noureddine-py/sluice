// Longer, randomised crash campaigns over the partition log (CTest label
// `stress`; run nightly and on demand, not on every change).
//
// Seeds: RIVET_STRESS_SEED (first seed, default 1000) and RIVET_STRESS_SEEDS
// (how many, default 4). Every failure message names its seed, and the seeds
// used are recorded as test properties, so any failure reproduces with
//   RIVET_STRESS_SEED=<seed> RIVET_STRESS_SEEDS=1 ctest --preset stress

#include <charconv>
#include <cstdlib>
#include <format>
#include <ostream>
#include <string_view>

#include <gtest/gtest.h>

#include "recovery/partition_workload.hpp"

namespace rivet::storage {
// Found by argument-dependent lookup; names the parameter in test output.
void PrintTo(Durability d, std::ostream* os) {
    *os << (d == Durability::fsync ? "fsync" : "os_buffered");
}
}  // namespace rivet::storage

namespace rivet::test {
namespace {

using storage::Durability;

std::uint64_t env_or(const char* name, std::uint64_t fallback) {
    // Read once at test start, before any thread exists.
    const char* raw = std::getenv(name);  // NOLINT(concurrency-mt-unsafe)
    if (raw == nullptr) {
        return fallback;
    }
    const std::string_view text(raw);
    std::uint64_t value = 0;
    const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc() || end != text.data() + text.size()) {
        ADD_FAILURE() << name << "='" << text << "' is not an unsigned integer";
        return fallback;
    }
    return value;
}

class PartitionCrashStress : public ::testing::TestWithParam<Durability> {};

TEST_P(PartitionCrashStress, RandomWorkloadsSurviveEveryCrashPoint) {
    const std::uint64_t first = env_or("RIVET_STRESS_SEED", 1000);
    const std::uint64_t count = env_or("RIVET_STRESS_SEEDS", 4);
    RecordProperty("first_seed", std::to_string(first));
    RecordProperty("seeds", std::to_string(count));
    std::uint64_t restarts = 0;
    for (std::uint64_t seed = first; seed < first + count; ++seed) {
        const PartitionWorkload workload{.seed = seed, .steps = 120, .durability = GetParam()};
        restarts += sweep_crash_after_every_mutation(workload).restarts;
        restarts += sweep_torn_writes(workload).restarts;
        if (HasFailure()) {
            ADD_FAILURE() << "reproduce with RIVET_STRESS_SEED=" << seed << " RIVET_STRESS_SEEDS=1";
            return;
        }
    }
    RecordProperty("restarts", std::to_string(restarts));
}

INSTANTIATE_TEST_SUITE_P(Durabilities, PartitionCrashStress,
                         ::testing::Values(Durability::fsync, Durability::os_buffered),
                         [](const ::testing::TestParamInfo<Durability>& param) {
                             return std::string(param.param == Durability::fsync ? "fsync"
                                                                                 : "os_buffered");
                         });

}  // namespace
}  // namespace rivet::test
