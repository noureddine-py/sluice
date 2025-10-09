#pragma once

// Measures heap allocation so tests can show that hostile lengths are rejected
// before memory is committed. allocation_probe.cpp replaces the global
// operator new/delete of the protocol test binary with thin malloc/free
// wrappers that report to the probe active on the calling thread.

#include <cstddef>

namespace rivet::protocol::test {

// Records the largest single allocation made by this thread while it is alive.
// Probes nest; the innermost one records.
class LargestAllocation {
  public:
    LargestAllocation() noexcept;
    LargestAllocation(const LargestAllocation&) = delete;
    LargestAllocation& operator=(const LargestAllocation&) = delete;
    ~LargestAllocation();

    [[nodiscard]] std::size_t bytes() const noexcept { return largest_; }

  private:
    std::size_t largest_ = 0;
    std::size_t* previous_;
};

}  // namespace rivet::protocol::test
