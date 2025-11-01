add_library(rivet_broker STATIC
  broker.cpp
  data_notifier.cpp
  partition_worker.cpp
  producer_state.cpp)
target_link_libraries(rivet_broker PUBLIC rivet_catalog rivet_consumer rivet_observability
  rivet_dep_asio)
rivet_set_warnings(rivet_broker)
