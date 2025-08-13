rivet_add_gtest(rivet_base_test
  LABEL unit
  SOURCES
    base/bytes_test.cpp
    base/checked_test.cpp
    base/clock_test.cpp
    base/crc32c_test.cpp
    base/result_test.cpp
  LIBS rivet_base rivet_test_support)
