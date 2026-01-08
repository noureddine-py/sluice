# Proves the installed SDK works for an application outside the tree:
#   1. installs the "sdk" component of the build tree into a fresh prefix;
#   2. checks the prefix holds only public headers and the package files;
#   3. configures and builds consumer/ with find_package(rivet) against it;
#   4. runs the result against a real server (rivet_test_server_host).
#
# cmake -DBUILD_DIR=... -DCONSUMER_SOURCE_DIR=... -DWORK_DIR=... -DHOST=...
#       -DGENERATOR=... -DMAKE_PROGRAM=... -DCXX_COMPILER=... -DBUILD_TYPE=...
#       [-DEXTRA_FLAGS=...] -P run_package_test.cmake
cmake_minimum_required(VERSION 3.25)

foreach(var BUILD_DIR CONSUMER_SOURCE_DIR WORK_DIR HOST GENERATOR CXX_COMPILER)
  if(NOT DEFINED ${var} OR "${${var}}" STREQUAL "")
    message(FATAL_ERROR "run_package_test.cmake: ${var} is required")
  endif()
endforeach()

set(prefix "${WORK_DIR}/prefix")
set(build "${WORK_DIR}/build")
file(REMOVE_RECURSE "${WORK_DIR}")

message(STATUS "installing the sdk component into ${prefix}")
execute_process(
  COMMAND "${CMAKE_COMMAND}" --install "${BUILD_DIR}" --prefix "${prefix}" --component sdk
  COMMAND_ERROR_IS_FATAL ANY)

# Only the public headers are installed, and nothing but the SDK's own files.
file(GLOB_RECURSE headers RELATIVE "${prefix}/include" "${prefix}/include/*")
list(SORT headers)
set(expected rivet/client.hpp rivet/consumer.hpp rivet/error.hpp rivet/producer.hpp
             rivet/rivet.hpp rivet/types.hpp)
if(NOT headers STREQUAL expected)
  message(FATAL_ERROR "installed headers are\n  ${headers}\nexpected\n  ${expected}")
endif()
file(GLOB_RECURSE archives "${prefix}/*/librivet.a")
list(LENGTH archives archive_count)
if(NOT archive_count EQUAL 1)
  message(FATAL_ERROR "expected one installed librivet.a, found: ${archives}")
endif()
file(GLOB_RECURSE configs "${prefix}/*/cmake/rivet/rivetConfig.cmake")
if(NOT configs)
  message(FATAL_ERROR "rivetConfig.cmake was not installed")
endif()

set(configure_args
  -S "${CONSUMER_SOURCE_DIR}" -B "${build}" -G "${GENERATOR}"
  "-DCMAKE_CXX_COMPILER=${CXX_COMPILER}"
  "-DCMAKE_PREFIX_PATH=${prefix}"
  -DCMAKE_FIND_USE_PACKAGE_REGISTRY=OFF
  -DCMAKE_FIND_USE_SYSTEM_PACKAGE_REGISTRY=OFF)
if(MAKE_PROGRAM)
  list(APPEND configure_args "-DCMAKE_MAKE_PROGRAM=${MAKE_PROGRAM}")
endif()
if(BUILD_TYPE)
  list(APPEND configure_args "-DCMAKE_BUILD_TYPE=${BUILD_TYPE}")
endif()
if(EXTRA_FLAGS)
  # An instrumented archive needs the same runtime in the application.
  list(APPEND configure_args "-DCMAKE_CXX_FLAGS=${EXTRA_FLAGS}"
                             "-DCMAKE_EXE_LINKER_FLAGS=${EXTRA_FLAGS}")
endif()
message(STATUS "configuring the external consumer project")
execute_process(COMMAND "${CMAKE_COMMAND}" ${configure_args} COMMAND_ERROR_IS_FATAL ANY)
message(STATUS "building the external consumer project")
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${build}" COMMAND_ERROR_IS_FATAL ANY)

message(STATUS "running it against an in-process server")
execute_process(
  COMMAND "${HOST}" -- "${build}/rivet_package_consumer" "{server}"
  RESULT_VARIABLE status)
if(NOT status EQUAL 0)
  message(FATAL_ERROR "the external consumer failed with status ${status}")
endif()
file(REMOVE_RECURSE "${WORK_DIR}")
