# Client SDK examples, described at the top of each source file. They link rivet::client,
# the same self-contained target the installed package exports, whose include
# path holds only the public headers: an example cannot use SDK internals.
foreach(example producer consumer idempotent_consumer)
  add_executable(rivet_example_${example} ${example}.cpp)
  target_link_libraries(rivet_example_${example} PRIVATE rivet::client)
  rivet_set_warnings(rivet_example_${example})
endforeach()
