# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

set(FED_FUZZ_HARNESSES arrow_ipc_fuzz csv_result_fuzz metadata_sidecar_fuzz zstd_shim_fuzz json_response_fuzz)
set(FED_FUZZ_MEMORY_LIMIT_MB 2048)
math(EXPR FED_FUZZ_TIMEOUT "${FEDERATION_FUZZ_SECONDS} + ${FEDERATION_TEST_TIMEOUT}")

foreach(harness IN LISTS FED_FUZZ_HARNESSES)
    add_executable(${harness} ${harness}.cpp harness.cpp ${FED_EXTENSION_OBJECTS})
    target_link_libraries(${harness} PRIVATE fed_unit_support)
    target_compile_options(${harness} PRIVATE ${FEDERATION_WARNING_FLAGS})
    target_compile_definitions(${harness} PRIVATE FED_FUZZ_MEMORY_LIMIT_MB=${FED_FUZZ_MEMORY_LIMIT_MB})
    target_link_options(${harness} PRIVATE -fsanitize=fuzzer)
    if(FEDERATION_SYMBOLIZER)
        target_compile_definitions(${harness} PRIVATE FED_FUZZ_SYMBOLIZER="${FEDERATION_SYMBOLIZER}")
    endif()
    set(corpus "${CMAKE_CURRENT_BINARY_DIR}/corpus/${harness}")
    file(MAKE_DIRECTORY "${corpus}" "${CMAKE_CURRENT_BINARY_DIR}/artifacts")
    add_test(NAME ${harness}
        COMMAND ${harness} -max_total_time=${FEDERATION_FUZZ_SECONDS} -timeout=30 -print_final_stats=1
                -rss_limit_mb=${FED_FUZZ_MEMORY_LIMIT_MB} -artifact_prefix=${CMAKE_CURRENT_BINARY_DIR}/artifacts/
                "${corpus}")
    set_tests_properties(${harness} PROPERTIES LABELS federation_fuzz TIMEOUT ${FED_FUZZ_TIMEOUT}
                         ENVIRONMENT "${FEDERATION_SANITIZER_ENVIRONMENT}")
endforeach()

target_sources(arrow_ipc_fuzz PRIVATE "${CMAKE_SOURCE_DIR}/test/unit/pipeline/pipeline_support.cpp")
target_include_directories(arrow_ipc_fuzz PRIVATE "${CMAKE_SOURCE_DIR}/test/unit/pipeline")
target_include_directories(metadata_sidecar_fuzz PRIVATE "${CMAKE_SOURCE_DIR}/test/unit/athena")
