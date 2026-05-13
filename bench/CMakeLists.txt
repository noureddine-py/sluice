# rivet-bench (docs/benchmarks/methodology.md). Not part of the runtime source
# count: the audit classifies bench/ separately.

string(TOUPPER "${CMAKE_BUILD_TYPE}" rivet_bench_config)
set(RIVET_BENCH_FLAGS "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_${rivet_bench_config}}")
string(STRIP "${RIVET_BENCH_FLAGS}" RIVET_BENCH_FLAGS)
configure_file(build_config.hpp.in "${CMAKE_CURRENT_BINARY_DIR}/build_config.hpp" @ONLY)

# The commit is taken at build time, not configure time, so a result always
# names the code it was built from.
add_custom_target(rivet_bench_commit
  COMMAND "${CMAKE_COMMAND}" -DSOURCE_DIR="${PROJECT_SOURCE_DIR}"
          -DOUT="${CMAKE_CURRENT_BINARY_DIR}/build_commit.hpp"
          -P "${CMAKE_CURRENT_SOURCE_DIR}/build_commit.cmake"
  BYPRODUCTS "${CMAKE_CURRENT_BINARY_DIR}/build_commit.hpp"
  COMMENT "Recording the source commit for rivet-bench")

add_executable(rivet-bench
  environment.cpp
  histogram.cpp
  main.cpp
  server.cpp
  stalled_reader.cpp
  workloads.cpp)
add_dependencies(rivet-bench rivet_bench_commit rivetd)
target_include_directories(rivet-bench PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(rivet-bench PRIVATE rivet_client rivet_operations)
target_compile_definitions(rivet-bench PRIVATE RIVET_BENCH_RIVETD="$<TARGET_FILE:rivetd>")
rivet_set_warnings(rivet-bench)

if(RIVET_BUILD_TESTS)
  include(GoogleTest)
  # One short run of every workload: proves the tool works end to end
  # against a real rivetd. The numbers are not checked.
  set(rivet_bench_smoke
    "publish|--payload-bytes 100 --batch-records 10"
    "publish_open|--payload-bytes 100 --batch-records 10 --model open --rate 50"
    "fetch|--records 2000 --partitions 2 --consumers 2"
    "e2e|--rate 200"
    "retention|--segment-bytes 65536 --retention-bytes 262144"
    "recovery|--log-mib 0,1 --segment-mib 1"
    "recovery_kill|--log-mib 1 --segment-mib 1 --stop kill --tail-kib 64")
  foreach(smoke IN LISTS rivet_bench_smoke)
    string(REPLACE "|" ";" smoke "${smoke}")
    list(GET smoke 0 name)
    list(GET smoke 1 args)
    string(REGEX REPLACE "_.*" "" workload "${name}")
    separate_arguments(args UNIX_COMMAND "${args}")
    set(timing --warmup 0.2 --duration 0.5 --repetitions 1)
    if(workload STREQUAL "recovery")
      set(timing --repetitions 1)
    endif()
    add_test(NAME bench_smoke_${name}
      COMMAND rivet-bench ${workload} ${timing} ${args}
              --json "${CMAKE_CURRENT_BINARY_DIR}/bench-smoke-${name}.json")
    set_tests_properties(bench_smoke_${name} PROPERTIES LABELS bench TIMEOUT 120)
  endforeach()
  # slow-consumer always runs once.
  add_test(NAME bench_smoke_slow_consumer
    COMMAND rivet-bench slow-consumer --warmup 0.2 --duration 0.5
            --stalled-readers 1 --stalled-requests 4
            --json "${CMAKE_CURRENT_BINARY_DIR}/bench-smoke-slow-consumer.json")
  set_tests_properties(bench_smoke_slow_consumer PROPERTIES LABELS bench TIMEOUT 120)
  add_executable(rivet_bench_histogram_test histogram_test.cpp histogram.cpp)
  target_link_libraries(rivet_bench_histogram_test PRIVATE GTest::gmock_main)
  rivet_set_warnings(rivet_bench_histogram_test)
  gtest_discover_tests(rivet_bench_histogram_test PROPERTIES LABELS bench)
endif()
