# rivetctl as a library (apps/rivetctl is a thin main), so tests run
# commands in-process. Built on the in-tree SDK; config supplies rivetd's
# size and duration syntax, security the UTC timestamp parser, operations
# the JSON writer.
add_library(rivet_cli STATIC
  arguments.cpp
  cli.cpp
  output.cpp)
target_link_libraries(rivet_cli PUBLIC rivet_client rivet_config rivet_security rivet_operations)
target_compile_definitions(rivet_cli PRIVATE RIVET_VERSION="${PROJECT_VERSION}")
rivet_set_warnings(rivet_cli)
