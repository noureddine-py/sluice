# Process-level acceptance tests: the built rivetd and rivet-admin binaries
# as child processes on temporary data directories and free ports
# (docs/engineering/acceptance.md). The wire client is Midat's test client
# until the SDK replaces it.
rivet_add_gtest(rivet_system_test
  LABEL system
  TIMEOUT 120
  SOURCES
    backup_restore_test.cpp
    crash_test.cpp
    data_test.cpp
    lifecycle_test.cpp
    support/rivetd_process.cpp
    support/wire.cpp
    ../integration/support/test_client.cpp
  LIBS rivet_protocol rivet_record rivet_security rivet_test_support rivet_dep_asio)
target_compile_definitions(rivet_system_test PRIVATE
  RIVETD_PATH="$<TARGET_FILE:rivetd>"
  RIVET_ADMIN_PATH="$<TARGET_FILE:rivet-admin>")
add_dependencies(rivet_system_test rivetd rivet-admin)
