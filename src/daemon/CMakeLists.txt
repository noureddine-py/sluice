add_library(rivet_daemon STATIC
  daemon.cpp)
target_link_libraries(rivet_daemon PUBLIC rivet_broker rivet_config rivet_observability rivet_server)
rivet_set_warnings(rivet_daemon)
