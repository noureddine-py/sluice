# librivet: the client SDK (include/rivet/ is its public interface).
#
# rivet_client is the in-tree library. It links the internal protocol and
# record libraries as usual, so in-tree targets that also link the server
# (tests) get one copy of those objects.
add_library(rivet_client STATIC
  backoff.cpp
  client.cpp
  consumer.cpp
  core.cpp
  producer.cpp
  types.cpp
  wire.cpp)
target_link_libraries(rivet_client PUBLIC rivet_protocol rivet_record PRIVATE rivet_dep_asio)
target_compile_definitions(rivet_client PRIVATE RIVET_SDK_VERSION="${PROJECT_VERSION}")
rivet_set_warnings(rivet_client)
