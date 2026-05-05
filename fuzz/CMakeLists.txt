# Fuzz targets (docs/development/fuzzing.md). With Clang every target links
# libFuzzer; with any other compiler it links a replay driver that runs the
# inputs named on its command line, so the seed corpus doubles as a test with
# GCC as well.

set(RIVET_FUZZ_TARGETS frame_decoder record_batch metadata_entry snapshot offset_index
    inspect_fields)
set(rivet_fuzz_libs_frame_decoder rivet_protocol)
set(rivet_fuzz_libs_record_batch rivet_record)
set(rivet_fuzz_libs_metadata_entry rivet_catalog)
set(rivet_fuzz_libs_snapshot rivet_catalog)
set(rivet_fuzz_libs_offset_index rivet_storage)
set(rivet_fuzz_libs_inspect_fields rivet_operations)

if(CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
  set(rivet_libfuzzer ON)
  # Coverage feedback must come from the code under test, not only from the
  # harnesses. Every other target in this tree also carries the sanitizer
  # runtime, which provides the hooks this instrumentation calls.
  foreach(lib rivet_base rivet_io rivet_record rivet_storage rivet_catalog rivet_protocol
          rivet_operations)
    target_compile_options(${lib} PRIVATE -fsanitize=fuzzer-no-link)
  endforeach()
else()
  set(rivet_libfuzzer OFF)
  add_library(rivet_fuzz_replay STATIC replay_main.cpp)
  rivet_set_warnings(rivet_fuzz_replay)
endif()

add_executable(rivet_fuzz_seeds make_seeds.cpp)
target_link_libraries(rivet_fuzz_seeds PRIVATE rivet_catalog rivet_protocol rivet_record rivet_storage)
rivet_set_warnings(rivet_fuzz_seeds)

set(rivet_seed_dir "${CMAKE_CURRENT_BINARY_DIR}/seeds")
add_test(NAME fuzz_seed_corpus COMMAND rivet_fuzz_seeds "${rivet_seed_dir}")
set_tests_properties(fuzz_seed_corpus PROPERTIES FIXTURES_SETUP fuzz_seeds LABELS fuzz)

foreach(target IN LISTS RIVET_FUZZ_TARGETS)
  set(exe rivet_fuzz_${target})
  add_executable(${exe} ${target}_fuzz.cpp)
  target_link_libraries(${exe} PRIVATE ${rivet_fuzz_libs_${target}})
  rivet_set_warnings(${exe})
  if(rivet_libfuzzer)
    target_compile_options(${exe} PRIVATE -fsanitize=fuzzer)
    target_link_options(${exe} PRIVATE -fsanitize=fuzzer)
  else()
    target_link_libraries(${exe} PRIVATE rivet_fuzz_replay)
  endif()

  # Runs every seed, plus any minimised regression inputs checked in under
  # fuzz/regressions/<target>/, exactly once (-runs=0 makes libFuzzer stop
  # after the initial corpus).
  set(corpora "${rivet_seed_dir}/${target}")
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/regressions/${target}")
    list(APPEND corpora "${CMAKE_CURRENT_SOURCE_DIR}/regressions/${target}")
  endif()
  add_test(NAME fuzz_${target}_corpus COMMAND ${exe} -runs=0 ${corpora})
  set_tests_properties(fuzz_${target}_corpus PROPERTIES
    FIXTURES_REQUIRED fuzz_seeds LABELS fuzz TIMEOUT 120)
endforeach()
