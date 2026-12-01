# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

# Formats (MODE=FIX) or verifies (MODE=CHECK, fails on any diff) the package's C++
# sources. Driven by the clang_format target in the root CMakeLists and by
# build-tools/bin/custom-build; the glob (cmake/format_sources.cmake) runs here at
# execution time so newly added files need no reconfigure. Vendored code under
# third_party/ is excluded, matching .clang-format-ignore.

foreach(required MODE CLANG_FORMAT SOURCE_DIR)
    if(NOT DEFINED ${required})
        message(FATAL_ERROR "Athena build: format.cmake needs -D${required}=<value>")
    endif()
endforeach()
if(NOT MODE MATCHES "^(FIX|CHECK)$")
    message(FATAL_ERROR "Athena build: MODE must be FIX or CHECK, got '${MODE}'")
endif()

include("${CMAKE_CURRENT_LIST_DIR}/format_sources.cmake")

if(MODE STREQUAL "FIX")
    set(format_args -i)
else()
    set(format_args --dry-run --Werror)
endif()

execute_process(
    COMMAND "${CLANG_FORMAT}" ${format_args} ${format_files}
    WORKING_DIRECTORY "${SOURCE_DIR}"
    RESULT_VARIABLE format_result)
if(NOT format_result EQUAL 0)
    if(MODE STREQUAL "CHECK")
        message(FATAL_ERROR "Athena build: clang-format check failed: the files above are not formatted. Build a git checkout "
                            "normally, where FEDERATION_FORMAT defaults to FIX, and commit the result.")
    endif()
    message(FATAL_ERROR "Athena build: clang-format -i failed with exit code ${format_result}")
endif()
