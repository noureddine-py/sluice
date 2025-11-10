#pragma once

// A deterministic partition workload and the model of what it was promised,
// shared by the crash campaigns. The model encodes the delivery contract's
// recovery guarantee (docs/contracts/delivery.md sections 3, 4, 8, 13):
//
// * every record acknowledged before the crash is present after recovery,
//   at the offset it was given, unless retention had already moved the log
//   start past it;
// * every record that is present was really appended at that offset (no
//   garbage, no reordering), and offsets are contiguous;
// * a record whose acknowledgement was never given may or may not be present
//   (its outcome is unknown), but only as a whole record.
//
// "Acknowledged" depends on durability: fsync acknowledges at a successful
// sync(), os_buffered at a successful append() (a process crash keeps
// written bytes, which is all these campaigns simulate).

#include <cstdint>
#include <filesystem>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "io/file_system.hpp"
#include "storage/partition_log.hpp"

namespace rivet::test {

class AcknowledgementModel {
  public:
    explicit AcknowledgementModel(storage::Durability durability) noexcept
        : durability_(durability) {}

    // Call before append(): these values may reach the file at `base`
    // whatever append() returns.
    void before_append(std::uint64_t base, const std::vector<std::string>& values);
    // Call with append()'s result for the attempt registered last.
    void after_append(const Result<storage::AppendResult>& result, const storage::PartitionLog& log,
                      std::uint64_t base, const std::vector<std::string>& values,
                      const storage::PartitionOffsets& before);
    void after_sync(const Status& status, const storage::PartitionLog& log,
                    const storage::PartitionOffsets& before);
    // Call after apply_retention() (whatever it returned): records below the
    // new log start are no longer promised.
    void after_retention(const storage::PartitionLog& log);

    // Checks a partition reopened with the real file system after a crash.
    // Reports violations as gtest failures.
    void verify_recovered(const storage::PartitionLog& log) const;

    [[nodiscard]] std::uint64_t acknowledged_end() const noexcept { return acknowledged_end_; }
    [[nodiscard]] std::uint64_t kept_from() const noexcept { return kept_from_; }

  private:
    storage::Durability durability_;
    std::map<std::uint64_t, std::set<std::string>> candidates_;  // every attempt per offset
    std::map<std::uint64_t, std::string> appended_;              // successful appends
    std::uint64_t appended_end_ = 0;
    std::uint64_t acknowledged_end_ = 0;
    std::uint64_t kept_from_ = 0;
};

struct PartitionWorkload {
    std::uint64_t seed = 1;
    std::size_t steps = 40;
    storage::Durability durability = storage::Durability::fsync;

    [[nodiscard]] storage::PartitionConfig config() const;
};

// Opens the partition in `dir` through `fs` (recovering or creating it) and
// runs `workload.steps` operations chosen by `workload.seed`: appends of one
// to three records, syncs, clock advances with roll_if_due, and size-based
// retention; then a final sync. Every outcome is fed to `model`. Operations
// keep running after failures, as a server's would until it noticed.
void run_partition_workload(io::FileSystem& fs, const std::filesystem::path& dir,
                            const PartitionWorkload& workload, AcknowledgementModel& model);

// Reopens `dir` with the real file system, as a restarted process would.
// The log refers to `clock`, which must outlive it.
[[nodiscard]] std::unique_ptr<storage::PartitionLog> reopen_partition(
    const std::filesystem::path& dir, const storage::PartitionConfig& config, const Clock& clock,
    storage::PartitionRecovery* recovery = nullptr);

// Every visible record from the log start, as (offset, value).
[[nodiscard]] std::vector<std::pair<std::uint64_t, std::string>> read_visible(
    const storage::PartitionLog& log);

// Names in `dir` that recovery should have removed (*.deleted, *.tmp).
[[nodiscard]] std::vector<std::string> leftover_files(const std::filesystem::path& dir);

// Crash campaigns over one workload. Each reports violations as gtest
// failures (naming the seed and crash point) and stops at the first failing
// crash point, since later ones usually repeat the same diagnosis.
struct SweepStats {
    std::uint64_t mutations = 0;         // mutating calls in a fault-free run
    std::uint64_t writes = 0;            // write_at calls in a fault-free run
    std::uint64_t segments_created = 0;  // in a fault-free run
    std::uint64_t segments_removed = 0;  // by retention, in a fault-free run
    std::uint64_t restarts = 0;          // crashed runs recovered and verified
};

// The workload without faults; checks that it satisfies the model too.
[[nodiscard]] SweepStats clean_run(const PartitionWorkload& workload);

// One run per crash point: crash_after(n) for every n up to the mutation
// count of a fault-free run, then a restart on the real file system.
SweepStats sweep_crash_after_every_mutation(const PartitionWorkload& workload);

// One run per write_at call and torn length (37 bytes: a partial batch
// header; 100: a header and part of the payload): the prefix lands, then the
// process dies.
SweepStats sweep_torn_writes(const PartitionWorkload& workload);

// For every crash point of the first sweep, crash again at every mutation
// of the recovery that follows, then restart once more.
SweepStats sweep_crashes_during_recovery(const PartitionWorkload& workload);

}  // namespace rivet::test
