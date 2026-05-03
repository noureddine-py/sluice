# Operational tooling behind rivet-admin: read-only inspection, export,
# backup and restore. OpenSSL provides SHA-256 for backup manifests; GLOBAL
# makes its imported targets visible to this library's consumers.
find_package(OpenSSL 3.0 REQUIRED COMPONENTS Crypto GLOBAL)

add_library(rivet_operations STATIC
  backup.cpp
  catalog_reader.cpp
  info.cpp
  inspect.cpp
  inspect_fields.cpp
  inspect_render.cpp
  json_writer.cpp
  log_reader.cpp
  manifest.cpp
  record_export.cpp
  repair.cpp
  sha256.cpp
  verify.cpp)
target_link_libraries(rivet_operations
  PUBLIC rivet_broker rivet_catalog rivet_storage rivet_record rivet_io
  PRIVATE OpenSSL::Crypto)
rivet_set_warnings(rivet_operations)
