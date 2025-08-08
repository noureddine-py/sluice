#pragma once

// Invariant checks. RIVET_ASSERT is always enabled and is reserved for cheap
// checks whose failure means memory safety or durability can no longer be
// guaranteed; the process aborts with a message instead of continuing.
// RIVET_DCHECK compiles away in NDEBUG builds.

namespace rivet::detail {
[[noreturn]] void assertion_failed(const char* expr, const char* message, const char* file,
                                   int line) noexcept;
}  // namespace rivet::detail

#define RIVET_ASSERT(cond, message)                                                  \
    do {                                                                             \
        if (!(cond)) [[unlikely]] {                                                  \
            ::rivet::detail::assertion_failed(#cond, (message), __FILE__, __LINE__); \
        }                                                                            \
    } while (false)

#ifdef NDEBUG
#define RIVET_DCHECK(cond, message) \
    do {                            \
    } while (false)
#else
#define RIVET_DCHECK(cond, message) RIVET_ASSERT(cond, message)
#endif
