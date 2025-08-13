add_library(rivet_base STATIC
  assert.cpp
  bytes.cpp
  clock.cpp
  crc32c.cpp
  error.cpp)
target_include_directories(rivet_base
  PUBLIC
    "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>"
    "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/src>")
target_compile_features(rivet_base PUBLIC cxx_std_20)
rivet_set_warnings(rivet_base)
