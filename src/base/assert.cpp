#include "base/assert.hpp"

#include <cstdio>
#include <cstdlib>

namespace rivet::detail {

void assertion_failed(const char* expr, const char* message, const char* file, int line) noexcept {
    // stdio rather than the logger: the logger may be the component that failed.
    // Nothing useful can be done if stderr itself fails; we abort regardless.
    (void)std::fprintf(stderr, "rivet: assertion failed: %s (%s) at %s:%d\n", expr, message, file,
                       line);
    (void)std::fflush(stderr);
    std::abort();
}

}  // namespace rivet::detail
