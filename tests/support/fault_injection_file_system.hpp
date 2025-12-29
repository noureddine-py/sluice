#pragma once

// A FileSystem decorator that injects deterministic failures in front of a
// real implementation, for recovery and failure-path tests.
//
// Faults are described by rules ("fail the 3rd sync_data on any path containing
// `00000000.log` with io_error"), by a byte budget that models a full disk, and
// by a crash point after which every mutating operation fails. Every call that
// is not failed is forwarded unchanged to the wrapped FileSystem, so after a
// simulated crash a test reopens the same directory with posix_file_system()
// and checks what recovery makes of exactly the bytes that reached it.
//
// What a crash models: the death of the process. Bytes that reached the
// wrapped FileSystem stay there, synced or not, as they would in the page
// cache. Loss of unsynced data on power failure is not modelled.
//
// Thread-safe: rule evaluation and counters are guarded by one mutex, which is
// never held while the wrapped FileSystem runs. Files returned by open() refer
// back to this object and must not outlive it.

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

#include "io/file_system.hpp"

namespace rivet::test {

// Every operation of io::FileSystem and io::File, for rules and counters.
enum class FsOp : std::uint8_t {
    open,
    create_directory,
    sync_directory,
    rename,
    remove_file,
    remove_tree,
    list_directory,
    exists,
    lock_exclusive,
    lock_shared,
    available_bytes,
    read_at,
    write_at,
    sync_data,
    sync,
    truncate,
    size,
};

inline constexpr std::size_t kFsOpCount = static_cast<std::size_t>(FsOp::size) + 1;

[[nodiscard]] std::string_view to_string(FsOp op) noexcept;

// FaultRule::times value: fail every matching call from the nth onwards.
inline constexpr std::uint64_t kEveryCall = std::numeric_limits<std::uint64_t>::max();

// Fails calls of one operation kind. A call matches when one of its paths
// (rename: either `from` or `to`; File operations: the file's path) passes
// both path filters; an empty filter accepts every path. The rule fails the
// matching calls numbered nth .. nth + times - 1, counting from 1.
struct FaultRule {
    FsOp op = FsOp::write_at;
    std::string path_contains{};
    // Called with the mutex held: must not call back into the file system.
    std::function<bool(const std::filesystem::path&)> path_matches{};
    std::uint64_t nth = 1;
    std::uint64_t times = 1;
    ErrorCode code = ErrorCode::io_error;
    // write_at only: forward the first `short_write` bytes (at most the whole
    // buffer) to the real file before failing, modelling a partial write.
    std::optional<std::size_t> short_write{};
    // Enter the crashed state once this fault has been injected. A short
    // write still lands its prefix, which models a torn final write.
    bool crash = false;
};

class FaultInjectionFileSystem final : public io::FileSystem {
  public:
    using RuleId = std::size_t;

    explicit FaultInjectionFileSystem(io::FileSystem& base) noexcept : base_(base) {}

    // Rules are evaluated in insertion order. Every matching active rule
    // counts the call; the first one whose window contains it injects its
    // fault. Aborts on a malformed rule (nth or times of 0, code ok,
    // short_write on an operation other than write_at).
    RuleId add_rule(FaultRule rule);

    // Number of calls the rule has failed so far; lets a test assert that the
    // fault it set up actually happened.
    [[nodiscard]] std::uint64_t times_fired(RuleId id) const;

    // Deactivates every rule. times_fired() keeps reporting their history.
    void clear_rules();

    // Accepts at most `bytes` more bytes through write_at, across all files.
    // A write that does not fit stores the prefix that does and fails with
    // no_space, as write(2) does on a full disk; once the budget is spent,
    // writes fail before storing anything. available_bytes() reports at most
    // the remaining budget. Overwrites consume budget like appends.
    void set_space_budget(std::uint64_t bytes);
    void clear_space_budget();

    // Lets `mutating_ops` more mutating operations proceed, then enters the
    // crashed state. Mutating operations are write_at, sync_data, sync,
    // truncate, create_directory, sync_directory, rename, remove_file,
    // remove_tree, lock_exclusive and open with a creating mode; syncs count
    // because they are what make state durable.
    void crash_after(std::uint64_t mutating_ops);

    // Enters the crashed state now. The state is permanent: every later
    // mutating operation fails with io_error without reaching the wrapped
    // FileSystem and without advancing any rule. Reads and queries still
    // pass through (and through the rules).
    void crash();
    [[nodiscard]] bool crashed() const;

    // Calls made by the code under test, including failed ones.
    [[nodiscard]] std::uint64_t count(FsOp op) const;
    [[nodiscard]] std::uint64_t mutating_count() const;

    [[nodiscard]] Result<std::unique_ptr<io::File>> open(const std::filesystem::path& path,
                                                         io::OpenMode mode) override;
    [[nodiscard]] Status create_directory(const std::filesystem::path& path) override;
    [[nodiscard]] Status sync_directory(const std::filesystem::path& path) override;
    [[nodiscard]] Status rename(const std::filesystem::path& from,
                                const std::filesystem::path& to) override;
    [[nodiscard]] Status remove_file(const std::filesystem::path& path) override;
    [[nodiscard]] Status remove_tree(const std::filesystem::path& path) override;
    [[nodiscard]] Result<std::vector<std::string>> list_directory(
        const std::filesystem::path& path) override;
    [[nodiscard]] Result<bool> exists(const std::filesystem::path& path) override;
    [[nodiscard]] Result<std::unique_ptr<io::FileLock>> lock_exclusive(
        const std::filesystem::path& path) override;
    [[nodiscard]] Result<std::unique_ptr<io::FileLock>> lock_shared(
        const std::filesystem::path& path) override;
    [[nodiscard]] Result<std::uint64_t> available_bytes(const std::filesystem::path& path) override;

  private:
    class InjectedFile;

    struct ArmedRule {
        FaultRule rule{};
        std::uint64_t seen = 0;
        std::uint64_t fired = 0;
        bool active = true;
    };

    // For write_at: when `error` is set, forward `prefix` bytes, then fail.
    struct WriteDecision {
        std::optional<Error> error{};
        std::size_t prefix = 0;
    };

    // Counts the call and returns the error to inject, if any.
    [[nodiscard]] Status admit(FsOp op, bool mutating, const std::filesystem::path& path,
                               const std::filesystem::path* other = nullptr);
    [[nodiscard]] WriteDecision admit_write(const std::filesystem::path& path, std::size_t size);

    // Both require mutex_ to be held.
    [[nodiscard]] std::optional<Error> check_crash(FsOp op, const std::filesystem::path& path);
    [[nodiscard]] ArmedRule* match_rules(FsOp op, const std::filesystem::path& path,
                                         const std::filesystem::path* other);

    io::FileSystem& base_;

    mutable std::mutex mutex_;
    std::vector<ArmedRule> rules_;                    // guarded by mutex_
    std::array<std::uint64_t, kFsOpCount> counts_{};  // guarded by mutex_
    std::uint64_t mutating_count_ = 0;                // guarded by mutex_
    std::optional<std::uint64_t> crash_budget_;       // guarded by mutex_
    std::optional<std::uint64_t> space_budget_;       // guarded by mutex_
    bool crashed_ = false;                            // guarded by mutex_
};

}  // namespace rivet::test
