# The SDK used as applications use it.
#
# rivet_test_server_host runs a real broker and server in-process and spawns
# the commands it is given against it (see server_host.cpp).
add_executable(rivet_test_server_host server_host.cpp)
target_link_libraries(rivet_test_server_host PRIVATE rivet_server rivet_test_support)
rivet_set_warnings(rivet_test_server_host)

# SdkPackage.FindPackageConsumer (label "package"): installs the SDK into a
# scratch prefix and builds and runs consumer/, a separate CMake project that
# only does find_package(rivet). An instrumented archive (sanitizers,
# coverage) needs the same flags in the application that links it.
set(_rivet_package_flags "")
if(RIVET_SANITIZER STREQUAL "address,undefined")
  set(_rivet_package_flags
      "-fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer")
elseif(RIVET_SANITIZER STREQUAL "thread")
  set(_rivet_package_flags "-fsanitize=thread -fno-omit-frame-pointer")
endif()
if(RIVET_COVERAGE)
  string(APPEND _rivet_package_flags " --coverage")
endif()
add_test(NAME SdkPackage.FindPackageConsumer
  COMMAND "${CMAKE_COMMAND}"
    "-DBUILD_DIR=${PROJECT_BINARY_DIR}"
    "-DCONSUMER_SOURCE_DIR=${CMAKE_CURRENT_SOURCE_DIR}/consumer"
    "-DWORK_DIR=${CMAKE_CURRENT_BINARY_DIR}/package-test"
    "-DHOST=$<TARGET_FILE:rivet_test_server_host>"
    "-DGENERATOR=${CMAKE_GENERATOR}"
    "-DMAKE_PROGRAM=${CMAKE_MAKE_PROGRAM}"
    "-DCXX_COMPILER=${CMAKE_CXX_COMPILER}"
    "-DBUILD_TYPE=${CMAKE_BUILD_TYPE}"
    "-DEXTRA_FLAGS=${_rivet_package_flags}"
    -P "${CMAKE_CURRENT_SOURCE_DIR}/run_package_test.cmake")
set_tests_properties(SdkPackage.FindPackageConsumer PROPERTIES LABELS package TIMEOUT 300)

# The examples, run against a real server (label "integration").
if(RIVET_BUILD_EXAMPLES)
  set(_host "$<TARGET_FILE:rivet_test_server_host>")
  set(_producer "$<TARGET_FILE:rivet_example_producer>")
  add_test(NAME SdkExamples.ProducerAndConsumer
    COMMAND "${CMAKE_COMMAND}"
      "-DCOMMAND=${_host}|--|${_producer}|{server}|100|--|$<TARGET_FILE:rivet_example_consumer>|{server}"
      "-DEXPECT=published 100 payments \\(0 failed\\)|consumed 100 payments, total amount 5050"
      -P "${CMAKE_CURRENT_SOURCE_DIR}/run_checked.cmake")
  # The second ledger run is offered every record again (the first never
  # committed) and applies none of them twice.
  set(_ledger "$<TARGET_FILE:rivet_example_idempotent_consumer>")
  add_test(NAME SdkExamples.IdempotentConsumer
    COMMAND "${CMAKE_COMMAND}"
      "-DCOMMAND=${_host}|--|${_producer}|{server}|100|--|${_ledger}|{server}|--sink|{tmp}/ledger|--skip-commit|--|${_ledger}|{server}|--sink|{tmp}/ledger"
      "-DEXPECT=applied 100 new payments, ignored 0 duplicates; balance 5050|applied 0 new payments, ignored 100 duplicates; balance 5050"
      -P "${CMAKE_CURRENT_SOURCE_DIR}/run_checked.cmake")
  set_tests_properties(SdkExamples.ProducerAndConsumer SdkExamples.IdempotentConsumer
    PROPERTIES LABELS integration TIMEOUT 120)
endif()
