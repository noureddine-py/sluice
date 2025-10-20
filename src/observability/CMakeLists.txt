add_library(rivet_observability STATIC
  http_endpoint.cpp
  log.cpp
  metrics.cpp)
target_link_libraries(rivet_observability PUBLIC rivet_base rivet_dep_asio)
rivet_set_warnings(rivet_observability)
