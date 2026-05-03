# rivet-admin and the operations library against data directories written
# by the real Broker (docs/operations/rivet-admin.md).
rivet_add_gtest(rivet_operations_test
  LABEL operations
  TIMEOUT 300
  SOURCES
    backup_test.cpp
    cli_test.cpp
    export_test.cpp
    fixture.cpp
    info_test.cpp
    inspect_fields_test.cpp
    inspect_test.cpp
    json_writer_test.cpp
    live_backup_test.cpp
    manifest_test.cpp
    repair_test.cpp
    verify_test.cpp
    ../cli/support/json_reader.cpp
  LIBS rivet_operations rivet_broker rivet_test_support)
target_compile_definitions(rivet_operations_test PRIVATE
  RIVET_ADMIN_PATH="$<TARGET_FILE:rivet-admin>")
add_dependencies(rivet_operations_test rivet-admin)
