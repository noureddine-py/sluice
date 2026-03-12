add_executable(rivetctl main.cpp)
target_link_libraries(rivetctl PRIVATE rivet_cli)
rivet_set_warnings(rivetctl)
install(TARGETS rivetctl RUNTIME DESTINATION bin)
