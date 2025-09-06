add_library(rivet_protocol STATIC
  frame.cpp
  frame_decoder.cpp)
target_link_libraries(rivet_protocol PUBLIC rivet_base)
rivet_set_warnings(rivet_protocol)
