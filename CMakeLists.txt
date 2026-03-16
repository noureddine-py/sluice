# 3.28: FetchContent EXCLUDE_FROM_ALL (see cmake/RivetDependencies.cmake).
cmake_minimum_required(VERSION 3.28)

project(rivet
  VERSION 0.1.0
  DESCRIPTION "Single-node durable event-streaming server, client library and tools"
  HOMEPAGE_URL "https://github.com/noureddine-py/rivet"
  LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
  message(FATAL_ERROR "Rivet 0.1 supports Linux only (see docs/contracts/delivery.md section 9)")
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
# Rivet uses no C++20 modules. Since 3.28 (CMP0155) CMake would scan every
# C++20 source for them, and with Clang it then writes @<obj>.modmap arguments
# into compile_commands.json; those files exist only after a build, so a
# configure-only clang-tidy run cannot parse any translation unit.
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

option(RIVET_BUILD_TESTS "Build the test suite" ${PROJECT_IS_TOP_LEVEL})
option(RIVET_BUILD_FUZZERS "Build fuzz targets (libFuzzer with Clang, corpus replay otherwise)" OFF)
option(RIVET_BUILD_BENCH "Build rivet-bench" ${PROJECT_IS_TOP_LEVEL})
option(RIVET_BUILD_EXAMPLES "Build the client SDK examples" ${PROJECT_IS_TOP_LEVEL})

list(APPEND CMAKE_MODULE_PATH "${PROJECT_SOURCE_DIR}/cmake")
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(RivetWarnings)
include(RivetSanitizers)

find_package(Threads REQUIRED)
include(RivetDependencies)

add_subdirectory(src)
add_subdirectory(apps)

if(RIVET_BUILD_EXAMPLES)
  add_subdirectory(examples)
endif()

if(RIVET_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

if(RIVET_BUILD_FUZZERS)
  add_subdirectory(fuzz)
endif()

if(RIVET_BUILD_BENCH)
  add_subdirectory(bench)
endif()
