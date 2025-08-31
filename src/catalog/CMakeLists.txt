add_library(rivet_catalog STATIC
  metadata_codec.cpp
  topic.cpp)
target_link_libraries(rivet_catalog PUBLIC rivet_storage)
rivet_set_warnings(rivet_catalog)
