# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/extension_metadata.cmake")

function(expect_version path want)
    fed_metadata_version_from_path("${path}" got)
    if(NOT got STREQUAL want)
        message(FATAL_ERROR "Athena build: version from '${path}' is '${got}', expected '${want}'")
    endif()
endfunction()

expect_version("/cache/packages/extension/extension-1.0.752.0/linux_x86_64/release/src" "v1.0.752.0")
expect_version("/home/user/releases/duckdb-athena-1.2.3" "v1.2.3")
expect_version("/home/user/duckdb-2.0.0/duckdb-athena-1.2.3" "v1.2.3")
expect_version("/home/user/workplace/project/src/extension" "")
expect_version("/home/user/duckdb-2.0.0/project/src" "")
expect_version("/releases/pkg-1.2.3/build/src" "")
expect_version("/tmp/build-2" "")
