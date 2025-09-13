add_library(rivet_consumer STATIC
  assignment.cpp
  group_coordinator.cpp)
target_link_libraries(rivet_consumer PUBLIC rivet_base)
rivet_set_warnings(rivet_consumer)
