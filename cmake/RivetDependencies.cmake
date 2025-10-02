# Third-party dependencies. Every archive is pinned by URL and SHA-256; see
# docs/engineering/dependencies.md for the rationale, licence and upgrade notes.
#
# Offline builds: point FETCHCONTENT_SOURCE_DIR_<NAME> at an unpacked copy, e.g.
#   -DFETCHCONTENT_SOURCE_DIR_ASIO=/path/to/asio-asio-1-38-2

include(FetchContent)

# Asio (standalone, header-only). Runtime dependency of the server and SDK
# implementation; never exposed through public SDK headers.
FetchContent_Declare(asio
  URL https://github.com/chriskohlhoff/asio/archive/refs/tags/asio-1-38-2.tar.gz
  URL_HASH SHA256=9f2648fa483e58a6bf848d970ee0ea650ca19ed7769dfa520ed4f7b8d27af1db
  DOWNLOAD_EXTRACT_TIMESTAMP ON)
FetchContent_MakeAvailable(asio)

add_library(rivet_dep_asio INTERFACE)
target_include_directories(rivet_dep_asio SYSTEM INTERFACE "${asio_SOURCE_DIR}/asio/include")
target_compile_definitions(rivet_dep_asio INTERFACE ASIO_STANDALONE ASIO_NO_DEPRECATED)
target_link_libraries(rivet_dep_asio INTERFACE Threads::Threads)
# GCC's -Wnull-dereference runs after inlining, so -isystem cannot hide it: at
# -O2 it reports a "potential null dereference" inside Asio's strand executor
# (the shared_ptr to strand_impl of a moved-from executor) in every
# translation unit that instantiates a strand. The path is unreachable. The
# suppression is limited to targets that use Asio and to GCC; all other
# first-party code keeps the warning.
target_compile_options(rivet_dep_asio INTERFACE
  $<$<CXX_COMPILER_ID:GNU>:-Wno-null-dereference>)

# GoogleTest. Development-only; built only with the test suite.
if(RIVET_BUILD_TESTS)
  FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.17.0.tar.gz
    URL_HASH SHA256=65fab701d9829d38cb77c14acdc431d2108bfdbf8979e40eb8ae567edf10b27c
    DOWNLOAD_EXTRACT_TIMESTAMP ON)
  set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
  set(BUILD_GMOCK ON CACHE BOOL "" FORCE)
  set(gtest_force_shared_crt OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)
endif()
