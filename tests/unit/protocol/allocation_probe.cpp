#include "allocation_probe.hpp"

#include <cstdlib>
#include <new>

namespace {

// Constant-initialised, so it is usable before and during static initialisation.
thread_local std::size_t* active_probe = nullptr;

void* try_allocate(std::size_t size) noexcept {
    if (active_probe != nullptr && size > *active_probe) {
        *active_probe = size;
    }
    // NOLINTNEXTLINE(cppcoreguidelines-no-malloc): this is the allocator itself.
    return std::malloc(size == 0 ? 1 : size);
}

void* allocate(std::size_t size) {
    if (void* p = try_allocate(size)) {
        return p;
    }
    throw std::bad_alloc();
}

void release(void* p) noexcept {
    // NOLINTNEXTLINE(cppcoreguidelines-no-malloc): pairs with allocate().
    std::free(p);
}

}  // namespace

namespace rivet::protocol::test {

LargestAllocation::LargestAllocation() noexcept : previous_(active_probe) {
    active_probe = &largest_;
}

LargestAllocation::~LargestAllocation() {
    active_probe = previous_;
}

}  // namespace rivet::protocol::test

// Replacements for every non-aligned global allocation function, so that each
// allocation and its deallocation go through the same malloc/free pair even
// under a sanitizer that intercepts the ones left alone. The aligned forms keep
// their library definitions, which pair with each other.
void* operator new(std::size_t size) {
    return allocate(size);
}
void* operator new[](std::size_t size) {
    return allocate(size);
}
void* operator new(std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
    return try_allocate(size);
}
void* operator new[](std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
    return try_allocate(size);
}
void operator delete(void* p) noexcept {
    release(p);
}
void operator delete[](void* p) noexcept {
    release(p);
}
void operator delete(void* p, std::size_t /*size*/) noexcept {
    release(p);
}
void operator delete[](void* p, std::size_t /*size*/) noexcept {
    release(p);
}
void operator delete(void* p, const std::nothrow_t& /*tag*/) noexcept {
    release(p);
}
void operator delete[](void* p, const std::nothrow_t& /*tag*/) noexcept {
    release(p);
}
