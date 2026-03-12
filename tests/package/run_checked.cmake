# Runs a command and checks its exit status and output (CTest's
# PASS_REGULAR_EXPRESSION would ignore the exit status).
#
# cmake "-DCOMMAND=prog|arg|..." ["-DEXPECT=regex1|regex2"] ["-DEXPECT_ERR=regex"]
#       ["-DEXPECT_EXIT=N"] -P run_checked.cmake
#
# EXPECT regexes must all match standard output, EXPECT_ERR ones standard
# error; EXPECT_EXIT defaults to 0.
cmake_minimum_required(VERSION 3.25)

string(REPLACE "|" ";" command "${COMMAND}")
string(REPLACE "|" ";" expectations "${EXPECT}")
string(REPLACE "|" ";" error_expectations "${EXPECT_ERR}")
if(NOT DEFINED EXPECT_EXIT)
  set(EXPECT_EXIT 0)
endif()
execute_process(COMMAND ${command} RESULT_VARIABLE status OUTPUT_VARIABLE output
                ERROR_VARIABLE errors)
message("${output}")
message("${errors}")
if(NOT status EQUAL EXPECT_EXIT)
  message(FATAL_ERROR "exited with status ${status}, expected ${EXPECT_EXIT}")
endif()
foreach(expectation IN LISTS expectations)
  if(NOT output MATCHES "${expectation}")
    message(FATAL_ERROR "standard output does not match: ${expectation}")
  endif()
endforeach()
foreach(expectation IN LISTS error_expectations)
  if(NOT errors MATCHES "${expectation}")
    message(FATAL_ERROR "standard error does not match: ${expectation}")
  endif()
endforeach()
