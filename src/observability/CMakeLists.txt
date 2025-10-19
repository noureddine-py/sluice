add_library(rivet_observability STATIC
  log.cpp
  metrics.cpp)
target_link_libraries(rivet_observability PUBLIC rivet_base)
rivet_set_warnings(rivet_observability)
