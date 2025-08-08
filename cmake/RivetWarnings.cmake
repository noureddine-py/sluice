# Compiler warnings for first-party targets. Third-party targets never call this
# function, so their warnings do not leak into ours (they are also included as
# SYSTEM headers).

option(RIVET_WARNINGS_AS_ERRORS "Treat compiler warnings as errors for first-party targets" OFF)

function(rivet_set_warnings target)
  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(${target} PRIVATE
      -Wall
      -Wextra
      -Wpedantic
      -Wshadow
      -Wconversion
      -Wsign-conversion
      -Wold-style-cast
      -Wnon-virtual-dtor
      -Woverloaded-virtual
      -Wcast-qual
      -Wformat=2
      -Wimplicit-fallthrough
      -Wnull-dereference
      -Wundef)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      target_compile_options(${target} PRIVATE
        -Wduplicated-cond
        -Wlogical-op
        -Wuseless-cast)
    endif()
    if(RIVET_WARNINGS_AS_ERRORS)
      target_compile_options(${target} PRIVATE -Werror)
    endif()
  endif()
endfunction()
