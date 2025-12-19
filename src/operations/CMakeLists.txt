# Operational tooling behind rivet-admin: read-only inspection of a data
# directory, and what is built on it.
add_library(rivet_operations STATIC
  catalog_reader.cpp
  json_writer.cpp
  log_reader.cpp
  record_export.cpp
  verify.cpp)
target_link_libraries(rivet_operations
  PUBLIC rivet_catalog rivet_storage rivet_record rivet_io)
rivet_set_warnings(rivet_operations)
