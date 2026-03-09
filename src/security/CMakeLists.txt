find_package(OpenSSL 3.0 REQUIRED)
# Imported targets are directory-scoped; every target that links
# rivet_security must be able to resolve them.
set_target_properties(OpenSSL::SSL OpenSSL::Crypto PROPERTIES IMPORTED_GLOBAL TRUE)

# TLS contexts and client stream setup, shared by the server and the client
# SDK. A library of its own so that the SDK bundles only this part.
add_library(rivet_tls STATIC tls.cpp)
target_link_libraries(rivet_tls PUBLIC rivet_base rivet_dep_asio OpenSSL::SSL OpenSSL::Crypto)
rivet_set_warnings(rivet_tls)

add_library(rivet_security STATIC
  acl.cpp
  credentials.cpp
  token.cpp)
target_link_libraries(rivet_security PUBLIC rivet_tls rivet_config rivet_dep_asio OpenSSL::SSL
                                            OpenSSL::Crypto)
rivet_set_warnings(rivet_security)
