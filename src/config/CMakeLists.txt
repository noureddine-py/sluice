add_library(rivet_config STATIC
  config_file.cpp
  settings.cpp)
target_link_libraries(rivet_config PUBLIC rivet_base)
rivet_set_warnings(rivet_config)
