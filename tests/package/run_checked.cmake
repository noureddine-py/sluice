# Runs a command and requires both a zero exit status and, in its standard
# output, every regular expression given (CTest's PASS_REGULAR_EXPRESSION
# would ignore the exit status).
#
# cmake "-DCOMMAND=prog|arg|..." "-DEXPECT=regex1|regex2" -P run_checked.cmake
cmake_minimum_required(VERSION 3.25)

string(REPLACE "|" ";" command "${COMMAND}")
string(REPLACE "|" ";" expectations "${EXPECT}")
execute_process(COMMAND ${command} RESULT_VARIABLE status OUTPUT_VARIABLE output)
message("${output}")
if(NOT status EQUAL 0)
  message(FATAL_ERROR "exited with status ${status}")
endif()
foreach(expectation IN LISTS expectations)
  if(NOT output MATCHES "${expectation}")
    message(FATAL_ERROR "output does not match: ${expectation}")
  endif()
endforeach()
