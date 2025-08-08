# Sanitizer selection. ASan and UBSan are combined; TSan must be built alone
# because it is incompatible with ASan. The flags are applied globally so that
# third-party code (Asio, GoogleTest) is instrumented consistently.

set(RIVET_SANITIZER "" CACHE STRING "Sanitizer set: empty, 'address,undefined', or 'thread'")
set_property(CACHE RIVET_SANITIZER PROPERTY STRINGS "" "address,undefined" "thread")

if(RIVET_SANITIZER)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    message(FATAL_ERROR "RIVET_SANITIZER requires GCC or Clang")
  endif()
  if(RIVET_SANITIZER STREQUAL "address,undefined")
    set(_rivet_san_flags -fsanitize=address,undefined -fno-sanitize-recover=undefined
                         -fno-omit-frame-pointer)
  elseif(RIVET_SANITIZER STREQUAL "thread")
    set(_rivet_san_flags -fsanitize=thread -fno-omit-frame-pointer)
  else()
    message(FATAL_ERROR "Unsupported RIVET_SANITIZER value '${RIVET_SANITIZER}'")
  endif()
  add_compile_options(${_rivet_san_flags})
  add_link_options(${_rivet_san_flags})
  message(STATUS "rivet: sanitizers enabled: ${RIVET_SANITIZER}")
endif()

option(RIVET_COVERAGE "Instrument first-party code for gcov-based coverage" OFF)
if(RIVET_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    message(FATAL_ERROR "RIVET_COVERAGE is supported with GCC (gcov/gcovr) only")
  endif()
  add_compile_options(--coverage -fprofile-update=atomic)
  add_link_options(--coverage)
endif()
