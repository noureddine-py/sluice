add_library(rivet_record STATIC
  batch_builder.cpp
  batch_format.cpp)
target_link_libraries(rivet_record PUBLIC rivet_base PRIVATE rivet_dep_zstd)
rivet_set_warnings(rivet_record)
