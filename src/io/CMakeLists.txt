add_library(rivet_io STATIC
  posix_file_system.cpp)
target_link_libraries(rivet_io PUBLIC rivet_base)
rivet_set_warnings(rivet_io)
