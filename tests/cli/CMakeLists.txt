# rivetctl tests.
#
# rivet_cli_unit_test: parsing, the exit-code table and text formats.
rivet_add_gtest(rivet_cli_unit_test
  LABEL unit
  SOURCES cli_arguments_test.cpp
  LIBS rivet_cli)

# rivet_cli_test: every command in-process (cli::run with captured streams)
# against a real broker and server, plain, with tokens and ACLs, and TLS.
rivet_add_gtest(rivet_cli_test
  LABEL integration
  TIMEOUT 120
  SOURCES
    cli_test.cpp
    support/json_reader.cpp
    ../integration/support/test_certs.cpp
    ../integration/support/test_client.cpp
  LIBS rivet_cli rivet_server rivet_test_support)

# The real binary: argv, environment, streams and exit status wiring.
set(_ctl "$<TARGET_FILE:rivetctl>")
add_test(NAME Rivetctl.EndToEnd
  COMMAND "${CMAKE_COMMAND}"
    "-DCOMMAND=$<TARGET_FILE:rivet_test_server_host>|--|${_ctl}|--server|{server}|topic|create|e2e|--partitions|2|--|${_ctl}|--server|{server}|publish|e2e|--partition|1|hello|world|--|${_ctl}|--server|{server}|--json|consume|e2e|--max|2"
    "-DEXPECT=topic +e2e|e2e/1@1 durable|\"partition\":1,\"offset\":1,.*\"value\":\"world\""
    -P "${PROJECT_SOURCE_DIR}/tests/package/run_checked.cmake")
add_test(NAME Rivetctl.UnreachableServerExits3
  COMMAND "${CMAKE_COMMAND}"
    "-DCOMMAND=${_ctl}|--server|127.0.0.1:1|--timeout|300ms|status"
    "-DEXPECT_EXIT=3"
    "-DEXPECT_ERR=cannot reach the server at 127.0.0.1:1"
    -P "${PROJECT_SOURCE_DIR}/tests/package/run_checked.cmake")
set_tests_properties(Rivetctl.EndToEnd Rivetctl.UnreachableServerExits3
  PROPERTIES LABELS integration TIMEOUT 60)
