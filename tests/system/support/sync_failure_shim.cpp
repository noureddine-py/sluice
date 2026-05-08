// A test-only LD_PRELOAD library that makes fsync(2) and fdatasync(2) fail
// with EIO for files under a chosen directory, so a process-level test can
// show what rivetd does when the device stops making data durable
// (docs/engineering/acceptance.md, scenario 11).
//
// Disarmed it passes every call through. It is armed by the file named in
// RIVET_SYNC_FAILURE_TRIGGER: while that file exists, its contents (an
// absolute directory, without a trailing slash) name the directory whose
// files' syncs fail. The trigger is read on every sync, so a test can arm
// and disarm it while rivetd runs. Each failed call is logged on stderr as
// "rivet-sync-failure-shim: failing <call> of <path>".
//
// Everything here runs inside rivetd, on whichever thread syncs: only
// async-signal-safe calls, no allocation, no stdio.

#include <array>
#include <bit>
#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <fcntl.h>
#include <string_view>
#include <unistd.h>

namespace {

using SyncFn = int (*)(int);

constexpr std::size_t kPathMax = 4096;

SyncFn next(const char* name) {
    return std::bit_cast<SyncFn>(::dlsym(RTLD_NEXT, name));
}

void say(std::string_view text) {
    (void)!::write(STDERR_FILENO, text.data(), text.size());
}

// Whether a sync of `fd` must fail now; `path` receives the file's path.
bool armed_for(int fd, std::array<char, kPathMax>& path, std::size_t& path_size) {
    const char* trigger =
        std::getenv("RIVET_SYNC_FAILURE_TRIGGER");  // NOLINT(concurrency-mt-unsafe)
    if (trigger == nullptr) {
        return false;
    }
    const int t = ::open(trigger, O_RDONLY | O_CLOEXEC);
    if (t < 0) {
        return false;  // disarmed
    }
    std::array<char, kPathMax> dir{};
    ssize_t dir_size = ::read(t, dir.data(), dir.size());
    ::close(t);
    while (dir_size > 0 && dir[static_cast<std::size_t>(dir_size) - 1] == '\n') {
        --dir_size;
    }
    if (dir_size <= 0) {
        return false;
    }
    std::array<char, 64> link{};
    std::array<char, 20> digits{};
    std::size_t n = 0;
    for (unsigned v = static_cast<unsigned>(fd); n == 0 || v != 0; v /= 10) {
        digits[n++] = static_cast<char>('0' + v % 10);
    }
    constexpr std::string_view kPrefix = "/proc/self/fd/";
    std::memcpy(link.data(), kPrefix.data(), kPrefix.size());
    for (std::size_t i = 0; i < n; ++i) {
        link[kPrefix.size() + i] = digits[n - 1 - i];
    }
    const ssize_t size = ::readlink(link.data(), path.data(), path.size());
    if (size <= 0) {
        return false;
    }
    path_size = static_cast<std::size_t>(size);
    const std::string_view file(path.data(), path_size);
    const std::string_view target(dir.data(), static_cast<std::size_t>(dir_size));
    return file.starts_with(target) && (file.size() == target.size() || file[target.size()] == '/');
}

int intercept(int fd, std::string_view call, SyncFn real) {
    std::array<char, kPathMax> path{};
    std::size_t path_size = 0;
    if (!armed_for(fd, path, path_size)) {
        if (real == nullptr) {
            errno = ENOSYS;
            return -1;
        }
        return real(fd);
    }
    say("rivet-sync-failure-shim: failing ");
    say(call);
    say(" of ");
    say(std::string_view(path.data(), path_size));
    say("\n");
    errno = EIO;
    return -1;
}

}  // namespace

extern "C" {

// NOLINTNEXTLINE(readability-inconsistent-declaration-parameter-name): libc's names
int fsync(int fd) {
    static const SyncFn real = next("fsync");
    return intercept(fd, "fsync", real);
}

int fdatasync(int fd) {
    static const SyncFn real = next("fdatasync");
    return intercept(fd, "fdatasync", real);
}

}  // extern "C"
