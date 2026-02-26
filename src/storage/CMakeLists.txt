add_library(rivet_storage STATIC
  offset_index.cpp
  partition_log.cpp
  recovery_checkpoint.cpp
  repair.cpp
  repair_apply.cpp
  segment.cpp
  segment_format.cpp)
target_link_libraries(rivet_storage PUBLIC rivet_record rivet_io)
rivet_set_warnings(rivet_storage)
