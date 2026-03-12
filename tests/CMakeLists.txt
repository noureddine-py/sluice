include(GoogleTest)

# rivet_add_gtest(<name> LABEL <label> SOURCES <files...> LIBS <targets...>)
# Builds one test executable and registers each GoogleTest case with CTest.
function(rivet_add_gtest name)
  cmake_parse_arguments(ARG "" "LABEL;TIMEOUT" "SOURCES;LIBS" ${ARGN})
  if(NOT ARG_TIMEOUT)
    set(ARG_TIMEOUT 60)
  endif()
  add_executable(${name} ${ARG_SOURCES})
  target_link_libraries(${name} PRIVATE ${ARG_LIBS} GTest::gmock_main)
  rivet_set_warnings(${name})
  gtest_discover_tests(${name}
    DISCOVERY_TIMEOUT 60
    PROPERTIES LABELS "${ARG_LABEL}" TIMEOUT ${ARG_TIMEOUT})
endfunction()

add_subdirectory(support)
add_subdirectory(unit)
add_subdirectory(recovery)
add_subdirectory(integration)
add_subdirectory(operations)
add_subdirectory(client)
add_subdirectory(package)
add_subdirectory(cli)
add_subdirectory(system)
