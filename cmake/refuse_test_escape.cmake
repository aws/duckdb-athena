# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

string(TOUPPER "${CONFIG}" config)
if(config STREQUAL "")
    message(STATUS "Athena build: endpoint escape scan skipped for an untyped build. Use a Release configuration for a "
                   "distributable artifact.")
    return()
endif()
file(STRINGS "${ARTIFACT}" hits LIMIT_COUNT 1 REGEX "TEST-ONLY (BYPASS ACTIVE|BYPASS of the production endpoint allowlist|endpoint allowlist bypass)")
if(config STREQUAL "DEBUG")
    if(NOT hits)
        message(FATAL_ERROR "Athena build: ${ARTIFACT} lacks the escape announcement a Debug build compiles in, so the marker "
                            "text in this script has drifted from src/aws/sigv4.cpp")
    endif()
elseif(hits)
    message(FATAL_ERROR "Athena build: ${ARTIFACT} carries the test-only endpoint escape, and a ${CONFIG} build must define "
                        "NDEBUG")
endif()
