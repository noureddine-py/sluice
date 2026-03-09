# librivet: the client SDK (include/rivet/ is its public interface).
#
# rivet_client is the in-tree library. It links the internal protocol and
# record libraries as usual, so in-tree targets that also link the server
# (tests) get one copy of those objects.
#
# rivet_sdk is the installable library, exported as rivet::client: the SDK's
# objects together with the objects of every internal library it uses (base,
# record, protocol, the TLS part of security) and of zstd (batch compression),
# so the installed archive is self-contained and no internal header or
# library is installed. Asio is header-only and compiled into the SDK's
# objects; the system's OpenSSL 3 is a dependency of the package. None of
# them appears in a public header.
add_library(rivet_client STATIC
  backoff.cpp
  client.cpp
  consumer.cpp
  core.cpp
  producer.cpp
  types.cpp
  wire.cpp)
target_link_libraries(rivet_client PUBLIC rivet_protocol rivet_record rivet_tls rivet_dep_asio)
target_compile_definitions(rivet_client PRIVATE RIVET_SDK_VERSION="${PROJECT_VERSION}")
rivet_set_warnings(rivet_client)

add_library(rivet_sdk STATIC
  $<TARGET_OBJECTS:rivet_client>
  $<TARGET_OBJECTS:rivet_protocol>
  $<TARGET_OBJECTS:rivet_record>
  $<TARGET_OBJECTS:rivet_base>
  $<TARGET_OBJECTS:rivet_tls>
  $<TARGET_OBJECTS:libzstd_static>)
set_target_properties(rivet_sdk PROPERTIES
  OUTPUT_NAME rivet
  EXPORT_NAME client
  LINKER_LANGUAGE CXX)
target_include_directories(rivet_sdk INTERFACE
  "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>"
  "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>")
target_compile_features(rivet_sdk INTERFACE cxx_std_20)
# TLS uses the system's OpenSSL 3, which the package finds again.
target_link_libraries(rivet_sdk INTERFACE Threads::Threads OpenSSL::SSL OpenSSL::Crypto)
add_library(rivet::client ALIAS rivet_sdk)

# Installation (component "sdk"): headers, the archive and a CMake package,
# so that find_package(rivet) provides rivet::client.
set(_rivet_cmake_dir "${CMAKE_INSTALL_LIBDIR}/cmake/rivet")
install(TARGETS rivet_sdk EXPORT rivetTargets
  ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}" COMPONENT sdk
  INCLUDES DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}")
install(DIRECTORY "${PROJECT_SOURCE_DIR}/include/rivet"
  DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
  COMPONENT sdk
  FILES_MATCHING PATTERN "*.hpp")
install(EXPORT rivetTargets
  NAMESPACE rivet::
  FILE rivetTargets.cmake
  DESTINATION "${_rivet_cmake_dir}"
  COMPONENT sdk)
configure_package_config_file("${PROJECT_SOURCE_DIR}/cmake/rivetConfig.cmake.in"
  "${CMAKE_CURRENT_BINARY_DIR}/rivetConfig.cmake"
  INSTALL_DESTINATION "${_rivet_cmake_dir}")
# 0.x releases promise compatibility only within a minor version.
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/rivetConfigVersion.cmake"
  VERSION "${PROJECT_VERSION}"
  COMPATIBILITY SameMinorVersion)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/rivetConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/rivetConfigVersion.cmake"
  DESTINATION "${_rivet_cmake_dir}"
  COMPONENT sdk)
