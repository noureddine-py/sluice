add_library(rivet_test_support STATIC
  batches.cpp
  fault_injection_file_system.cpp
  file_damage.cpp
  manual_clock.cpp
  temp_dir.cpp)
target_include_directories(rivet_test_support PUBLIC "${PROJECT_SOURCE_DIR}/tests")
target_link_libraries(rivet_test_support PUBLIC rivet_record rivet_io GTest::gtest)
rivet_set_warnings(rivet_test_support)
