add_library(rivet_protocol STATIC
  auth_messages.cpp
  body_codec.cpp
  envelope.cpp
  frame.cpp
  frame_decoder.cpp
  group_messages.cpp
  hello.cpp
  partition_messages.cpp
  producer_messages.cpp
  status_messages.cpp
  topic_messages.cpp)
target_link_libraries(rivet_protocol PUBLIC rivet_base)
rivet_set_warnings(rivet_protocol)
