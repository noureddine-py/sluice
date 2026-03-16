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
  workloads.cpp)
add_dependencies(rivet-bench rivet_bench_commit rivetd)
target_include_directories(rivet-bench PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(rivet-bench PRIVATE rivet_client rivet_operations)
target_compile_definitions(rivet-bench PRIVATE RIVET_BENCH_RIVETD="$<TARGET_FILE:rivetd>")
rivet_set_warnings(rivet-bench)

if(RIVET_BUILD_TESTS)
  include(GoogleTest)
  # Proves the tool runs end to end; the numbers are not checked.
  add_test(NAME bench_smoke_publish
    COMMAND rivet-bench publish --warmup 0.2 --duration 0.5 --repetitions 1
            --payload-bytes 100 --batch-records 10
            --json "${CMAKE_CURRENT_BINARY_DIR}/bench-smoke-publish.json")
  add_test(NAME bench_smoke_recovery
    COMMAND rivet-bench recovery --repetitions 1 --log-mib 0,1 --segment-mib 1
            --json "${CMAKE_CURRENT_BINARY_DIR}/bench-smoke-recovery.json")
  set_tests_properties(bench_smoke_publish bench_smoke_recovery PROPERTIES
    LABELS bench TIMEOUT 120)
  add_executable(rivet_bench_histogram_test histogram_test.cpp histogram.cpp)
  target_link_libraries(rivet_bench_histogram_test PRIVATE GTest::gmock_main)
  rivet_set_warnings(rivet_bench_histogram_test)
  gtest_discover_tests(rivet_bench_histogram_test PROPERTIES LABELS bench)
endif()
