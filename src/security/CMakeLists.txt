find_package(OpenSSL 3.0 REQUIRED)
# Imported targets are directory-scoped; every target that links
# rivet_security must be able to resolve them.
set_target_properties(OpenSSL::SSL OpenSSL::Crypto PROPERTIES IMPORTED_GLOBAL TRUE)

add_library(rivet_security STATIC
  acl.cpp
  credentials.cpp
  tls.cpp
  token.cpp)
target_link_libraries(rivet_security PUBLIC rivet_config rivet_dep_asio OpenSSL::SSL OpenSSL::Crypto)
rivet_set_warnings(rivet_security)
