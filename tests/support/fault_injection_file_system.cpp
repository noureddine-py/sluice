#include "support/fault_injection_file_system.hpp"

#include <algorithm>
#include <utility>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet::test {

namespace fs = std::filesystem;

std::string_view to_string(FsOp op) noexcept {
    switch (op) {
        case FsOp::open:
            return "open";
        case FsOp::create_directory:
            return "create_directory";
        case FsOp::sync_directory:
            return "sync_directory";
        case FsOp::rename:
            return "rename";
        case FsOp::remove_file:
            return "remove_file";
        case FsOp::remove_tree:
            return "remove_tree";
        case FsOp::list_directory:
            return "list_directory";
        case FsOp::exists:
            return "exists";
        case FsOp::lock_exclusive:
            return "lock_exclusive";
        case FsOp::lock_shared:
            return "lock_shared";
        case FsOp::available_bytes:
            return "available_bytes";
        case FsOp::read_at:
            return "read_at";
        case FsOp::write_at:
            return "write_at";
        case FsOp::sync_data:
            return "sync_data";
        case FsOp::sync:
            return "sync";
        case FsOp::truncate:
            return "truncate";
        case FsOp::size:
            return "size";
    }
    return "unknown";
}

namespace {

std::size_t index_of(FsOp op) noexcept {
    return static_cast<std::size_t>(op);
}

bool path_matches(const FaultRule& rule, const fs::path& path) {
    if (!rule.path_contains.empty()
        && path.string().find(rule.path_contains) == std::string::npos) {
        return false;
    }
    return !rule.path_matches || rule.path_matches(path);
}

bool creates(io::OpenMode mode) noexcept {
    return mode == io::OpenMode::create_exclusive || mode == io::OpenMode::create_or_open;
}

}  // namespace

// Forwards to the wrapped file after asking the owning file system whether to
// inject a fault. Holds no state of its own beyond the wrapped handle.
class FaultInjectionFileSystem::InjectedFile final : public io::File {
  public:
    InjectedFile(FaultInjectionFileSystem& owner, std::unique_ptr<io::File> base) noexcept
        : owner_(owner), base_(std::move(base)) {}

    Result<std::size_t> read_at(std::uint64_t offset, MutableByteSpan dst) const override {
        RIVET_TRY(owner_.admit(FsOp::read_at, false, path()));
        return base_->read_at(offset, dst);
    }

    Status write_at(std::uint64_t offset, ByteSpan src) override {
        WriteDecision decision = owner_.admit_write(path(), src.size());
        if (!decision.error) {
            return base_->write_at(offset, src);
        }
        if (decision.prefix > 0) {
            // A genuine failure of the prefix write is more informative than
            // the injected one, so it wins.
            RIVET_TRY(base_->write_at(offset, src.first(decision.prefix)));
        }
        return std::move(*decision.error);
    }

    Status sync_data() override {
        RIVET_TRY(owner_.admit(FsOp::sync_data, true, path()));
        return base_->sync_data();
    }

    Status sync() override {
        RIVET_TRY(owner_.admit(FsOp::sync, true, path()));
        return base_->sync();
    }

    Status truncate(std::uint64_t size) override {
        RIVET_TRY(owner_.admit(FsOp::truncate, true, path()));
        return base_->truncate(size);
    }

    Result<std::uint64_t> size() const override {
        RIVET_TRY(owner_.admit(FsOp::size, false, path()));
        return base_->size();
    }

    const fs::path& path() const noexcept override { return base_->path(); }

  private:
    FaultInjectionFileSystem& owner_;
    std::unique_ptr<io::File> base_;
};

FaultInjectionFileSystem::RuleId FaultInjectionFileSystem::add_rule(FaultRule rule) {
    RIVET_ASSERT(rule.nth >= 1, "FaultRule::nth counts from 1");
    RIVET_ASSERT(rule.times >= 1, "FaultRule::times must be at least 1");
    RIVET_ASSERT(rule.code != ErrorCode::ok, "FaultRule::code must be an error");
    const bool short_write_applies = !rule.short_write || rule.op == FsOp::write_at;
    RIVET_ASSERT(short_write_applies, "FaultRule::short_write applies only to write_at");
    const std::scoped_lock lock(mutex_);
    rules_.push_back(ArmedRule{.rule = std::move(rule)});
    return rules_.size() - 1;
}

std::uint64_t FaultInjectionFileSystem::times_fired(RuleId id) const {
    const std::scoped_lock lock(mutex_);
    RIVET_ASSERT(id < rules_.size(), "unknown fault rule id");
    return rules_[id].fired;
}

void FaultInjectionFileSystem::clear_rules() {
    const std::scoped_lock lock(mutex_);
    for (ArmedRule& armed : rules_) {
        armed.active = false;
    }
}

void FaultInjectionFileSystem::set_space_budget(std::uint64_t bytes) {
    const std::scoped_lock lock(mutex_);
    space_budget_ = bytes;
}

void FaultInjectionFileSystem::clear_space_budget() {
    const std::scoped_lock lock(mutex_);
    space_budget_.reset();
}

void FaultInjectionFileSystem::crash_after(std::uint64_t mutating_ops) {
    const std::scoped_lock lock(mutex_);
    crash_budget_ = mutating_ops;
}

void FaultInjectionFileSystem::crash() {
    const std::scoped_lock lock(mutex_);
    crashed_ = true;
}

bool FaultInjectionFileSystem::crashed() const {
    const std::scoped_lock lock(mutex_);
    return crashed_;
}

std::uint64_t FaultInjectionFileSystem::count(FsOp op) const {
    const std::scoped_lock lock(mutex_);
    return counts_[index_of(op)];
}

std::uint64_t FaultInjectionFileSystem::mutating_count() const {
    const std::scoped_lock lock(mutex_);
    return mutating_count_;
}

std::optional<Error> FaultInjectionFileSystem::check_crash(FsOp op, const fs::path& path) {
    ++mutating_count_;
    if (!crashed_ && crash_budget_) {
        if (*crash_budget_ == 0) {
            crashed_ = true;
            crash_budget_.reset();
        } else {
            --*crash_budget_;
        }
    }
    if (crashed_) {
        return make_error(ErrorCode::io_error,
                          "injected crash: {} {} after simulated process death", to_string(op),
                          path.string());
    }
    return std::nullopt;
}

FaultInjectionFileSystem::ArmedRule* FaultInjectionFileSystem::match_rules(FsOp op,
                                                                           const fs::path& path,
                                                                           const fs::path* other) {
    ArmedRule* firing = nullptr;
    for (ArmedRule& armed : rules_) {
        const FaultRule& rule = armed.rule;
        if (!armed.active || rule.op != op) {
            continue;
        }
        if (!path_matches(rule, path) && (other == nullptr || !path_matches(rule, *other))) {
            continue;
        }
        ++armed.seen;
        const bool in_window = armed.seen >= rule.nth && armed.seen - rule.nth < rule.times;
        if (in_window && firing == nullptr) {
            ++armed.fired;
            firing = &armed;
        }
    }
    return firing;
}

Status FaultInjectionFileSystem::admit(FsOp op, bool mutating, const fs::path& path,
                                       const fs::path* other) {
    const std::scoped_lock lock(mutex_);
    ++counts_[index_of(op)];
    if (mutating) {
        if (auto crash_error = check_crash(op, path)) {
            return std::move(*crash_error);
        }
    }
    ArmedRule* fired = match_rules(op, path, other);
    if (fired == nullptr) {
        return {};
    }
    if (fired->rule.crash) {
        crashed_ = true;
    }
    return make_error(fired->rule.code, "injected fault: {} {}", to_string(op), path.string());
}

FaultInjectionFileSystem::WriteDecision FaultInjectionFileSystem::admit_write(const fs::path& path,
                                                                              std::size_t size) {
    const std::scoped_lock lock(mutex_);
    ++counts_[index_of(FsOp::write_at)];
    if (auto crash_error = check_crash(FsOp::write_at, path)) {
        return {.error = std::move(crash_error), .prefix = 0};
    }

    std::size_t allowed = size;
    std::optional<ErrorCode> injected;
    if (ArmedRule* fired = match_rules(FsOp::write_at, path, nullptr)) {
        allowed = std::min(size, fired->rule.short_write.value_or(0));
        injected = fired->rule.code;
        if (fired->rule.crash) {
            crashed_ = true;
        }
    }
    if (space_budget_) {
        if (allowed > *space_budget_) {
            allowed = *space_budget_;  // below a size_t value, so it fits
            if (!injected) {
                injected = ErrorCode::no_space;
            }
        }
        *space_budget_ -= allowed;
    }
    if (!injected) {
        return {};
    }
    return {.error = make_error(*injected, "injected fault: write_at {} stored {} of {} bytes",
                                path.string(), allowed, size),
            .prefix = allowed};
}

Result<std::unique_ptr<io::File>> FaultInjectionFileSystem::open(const fs::path& path,
                                                                 io::OpenMode mode) {
    RIVET_TRY(admit(FsOp::open, creates(mode), path));
    RIVET_ASSIGN_OR_RETURN(std::unique_ptr<io::File> file, base_.open(path, mode));
    return std::unique_ptr<io::File>(std::make_unique<InjectedFile>(*this, std::move(file)));
}

Status FaultInjectionFileSystem::create_directory(const fs::path& path) {
    RIVET_TRY(admit(FsOp::create_directory, true, path));
    return base_.create_directory(path);
}

Status FaultInjectionFileSystem::sync_directory(const fs::path& path) {
    RIVET_TRY(admit(FsOp::sync_directory, true, path));
    return base_.sync_directory(path);
}

Status FaultInjectionFileSystem::rename(const fs::path& from, const fs::path& to) {
    RIVET_TRY(admit(FsOp::rename, true, from, &to));
    return base_.rename(from, to);
}

Status FaultInjectionFileSystem::remove_file(const fs::path& path) {
    RIVET_TRY(admit(FsOp::remove_file, true, path));
    return base_.remove_file(path);
}

Status FaultInjectionFileSystem::remove_tree(const fs::path& path) {
    RIVET_TRY(admit(FsOp::remove_tree, true, path));
    return base_.remove_tree(path);
}

Result<std::vector<std::string>> FaultInjectionFileSystem::list_directory(const fs::path& path) {
    RIVET_TRY(admit(FsOp::list_directory, false, path));
    return base_.list_directory(path);
}

Result<bool> FaultInjectionFileSystem::exists(const fs::path& path) {
    RIVET_TRY(admit(FsOp::exists, false, path));
    return base_.exists(path);
}

Result<std::unique_ptr<io::FileLock>> FaultInjectionFileSystem::lock_exclusive(
    const fs::path& path) {
    RIVET_TRY(admit(FsOp::lock_exclusive, true, path));
    return base_.lock_exclusive(path);
}

Result<std::unique_ptr<io::FileLock>> FaultInjectionFileSystem::lock_shared(const fs::path& path) {
    // Not a mutation: the file is neither created nor written.
    RIVET_TRY(admit(FsOp::lock_shared, false, path));
    return base_.lock_shared(path);
}

Result<std::uint64_t> FaultInjectionFileSystem::available_bytes(const fs::path& path) {
    RIVET_TRY(admit(FsOp::available_bytes, false, path));
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t real, base_.available_bytes(path));
    const std::scoped_lock lock(mutex_);
    return space_budget_ ? std::min(real, *space_budget_) : real;
}

}  // namespace rivet::test
