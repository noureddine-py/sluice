add_library(rivet_server STATIC
  access_control.cpp
  audit.cpp
  conversions.cpp
  dispatcher.cpp
  quota_policy.cpp
  quotas.cpp
  server.cpp
  server_config.cpp
  session.cpp
  transport.cpp)
target_link_libraries(rivet_server PUBLIC rivet_broker rivet_config rivet_protocol rivet_observability
  rivet_security rivet_dep_asio)
rivet_set_warnings(rivet_server)
