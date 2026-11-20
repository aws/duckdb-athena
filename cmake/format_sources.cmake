# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

# Collects the formattable first-party C++ sources under SOURCE_DIR into
# format_files. Shared by cmake/format.cmake (the FIX/CHECK run) and the root
# CMakeLists (the clang_format stamp dependencies). Callers may set
# FORMAT_GLOB_ARGS (e.g. CONFIGURE_DEPENDS) before including. Vendored code
# under third_party/ is excluded, matching .clang-format-ignore.

if(NOT DEFINED SOURCE_DIR)
    message(FATAL_ERROR "Athena build: format_sources.cmake needs SOURCE_DIR")
endif()
if(NOT DEFINED FORMAT_GLOB_ARGS)
    set(FORMAT_GLOB_ARGS "")
endif()

file(GLOB_RECURSE format_files ${FORMAT_GLOB_ARGS}
    "${SOURCE_DIR}/src/*.cpp"     "${SOURCE_DIR}/src/*.hpp"     "${SOURCE_DIR}/src/*.h"
    "${SOURCE_DIR}/athena/*.cpp"  "${SOURCE_DIR}/athena/*.hpp"  "${SOURCE_DIR}/athena/*.h"
    "${SOURCE_DIR}/test/*.cpp"    "${SOURCE_DIR}/test/*.hpp"    "${SOURCE_DIR}/test/*.h"
    "${SOURCE_DIR}/tests/*.cpp"   "${SOURCE_DIR}/tests/*.hpp"   "${SOURCE_DIR}/tests/*.h")
list(FILTER format_files EXCLUDE REGEX "/third_party/")
list(SORT format_files)
list(LENGTH format_files format_file_count)
if(format_file_count EQUAL 0)
    message(FATAL_ERROR "Athena build: format_sources.cmake found no C++ sources under '${SOURCE_DIR}'")
endif()
