# Fault-injection and crash campaigns against the real storage and catalog
# implementations (docs/development/recovery-testing.md).
add_library(rivet_recovery_support STATIC
  partition_workload.cpp)
target_include_directories(rivet_recovery_support PUBLIC "${PROJECT_SOURCE_DIR}/tests")
target_link_libraries(rivet_recovery_support PUBLIC rivet_storage rivet_test_support)
rivet_set_warnings(rivet_recovery_support)

rivet_add_gtest(rivet_recovery_test
  LABEL recovery
  TIMEOUT 600
  SOURCES
    catalog_faults_test.cpp
    data_directory_crash_test.cpp
    partition_log_crash_test.cpp
    partition_log_faults_test.cpp
  LIBS rivet_recovery_support rivet_catalog rivet_storage rivet_test_support)
