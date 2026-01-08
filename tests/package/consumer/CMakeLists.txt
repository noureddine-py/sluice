# A minimal application outside the Rivet tree: it finds the installed SDK
# with find_package() and nothing else. tests/package/run_package_test.cmake
# builds it against a fresh install prefix and runs it against a server.
cmake_minimum_required(VERSION 3.25)
project(rivet_package_consumer LANGUAGES CXX)

find_package(rivet 0.1 REQUIRED)

add_executable(rivet_package_consumer main.cpp)
target_link_libraries(rivet_package_consumer PRIVATE rivet::client)
