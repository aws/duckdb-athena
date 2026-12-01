# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

set(FED_UNIT_AREAS aws core sql arrow pipeline stream catalog athena glue)

set(FEDERATION_ATHENA_TEST_SHARDS 1 CACHE STRING "Number of Athena unit test processes (1-16)")
if(NOT FEDERATION_ATHENA_TEST_SHARDS MATCHES "^[1-9][0-9]*$" OR FEDERATION_ATHENA_TEST_SHARDS GREATER 16)
    message(FATAL_ERROR "Athena build: FEDERATION_ATHENA_TEST_SHARDS must be an integer from 1 to 16")
endif()

add_library(fed_unit_support OBJECT harness/fixture.cpp harness/ipc_builder.cpp harness/unit.cpp harness/zstd_ipc.cpp)
target_include_directories(fed_unit_support PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/harness"
    "${CMAKE_SOURCE_DIR}/src")
target_include_directories(fed_unit_support SYSTEM PUBLIC ${DUCKDB_INCLUDES})
get_target_property(fed_nanoarrow_includes nanoarrow INCLUDE_DIRECTORIES)
list(FILTER fed_nanoarrow_includes INCLUDE REGEX "flatcc")
if(NOT fed_nanoarrow_includes)
    message(FATAL_ERROR "Athena build: the nanoarrow target exposes no flatcc include directory, and harness/zstd_ipc.cpp "
                        "needs flatcc_builder.h")
endif()
target_include_directories(fed_unit_support SYSTEM PRIVATE ${fed_nanoarrow_includes})
target_compile_definitions(fed_unit_support PUBLIC DUCKDB_EXTENSION_MAIN DUCKDB_BUILD_LOADABLE_EXTENSION)
target_compile_options(fed_unit_support PRIVATE ${FEDERATION_WARNING_FLAGS})
target_link_libraries(fed_unit_support PUBLIC nanoarrow)
fed_link_duckdb_engine(fed_unit_support PUBLIC)
find_package(Threads REQUIRED)
target_link_libraries(fed_unit_support PUBLIC Threads::Threads)

foreach(area IN LISTS FED_UNIT_AREAS)
    file(GLOB area_sources CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/${area}/*.cpp")
    set(target fed_unit_${area}_tests)
    add_executable(${target} ${area_sources} ${FED_EXTENSION_OBJECTS})
    target_link_libraries(${target} PRIVATE fed_unit_support)
    target_compile_options(${target} PRIVATE ${FEDERATION_WARNING_FLAGS})
    if(area STREQUAL "athena")
        federation_add_test(${target} ${FEDERATION_ATHENA_TEST_SHARDS})
    else()
        federation_add_test(${target})
    endif()
endforeach()
target_compile_definitions(fed_unit_athena_tests PRIVATE FED_UNIT_SOURCE_DIR="${CMAKE_SOURCE_DIR}")
target_compile_definitions(fed_unit_core_tests PRIVATE FED_UNIT_SOURCE_DIR="${CMAKE_SOURCE_DIR}")
target_include_directories(fed_unit_athena_tests SYSTEM PRIVATE ${fed_nanoarrow_includes})

add_executable(fed_unit_runner_cases runner_cases.cpp harness/unit.cpp)
target_include_directories(fed_unit_runner_cases PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/harness")
target_compile_options(fed_unit_runner_cases PRIVATE ${FEDERATION_WARNING_FLAGS})
add_test(NAME fed_unit_runner_contract
    COMMAND "${CMAKE_COMMAND}" "-DRUNNER=$<TARGET_FILE:fed_unit_runner_cases>"
        -P "${CMAKE_SOURCE_DIR}/test/cmake/unit_runner_test.cmake")
set_tests_properties(fed_unit_runner_contract PROPERTIES
    LABELS federation_gate TIMEOUT ${FEDERATION_TEST_TIMEOUT}
    ENVIRONMENT "${FEDERATION_SANITIZER_ENVIRONMENT}")
set_property(GLOBAL APPEND PROPERTY FEDERATION_TEST_TARGETS fed_unit_runner_cases)

if(NOT WIN32 AND NOT FEDERATION_STATIC_BUILD)
    add_dependencies(fed_unit_core_tests athena_loadable_extension)
    target_compile_definitions(fed_unit_core_tests PRIVATE
        FED_UNIT_EXTENSION="$<TARGET_FILE:athena_loadable_extension>")
endif()

add_executable(fed_security_tests
    "${CMAKE_SOURCE_DIR}/test/security/security_tests.cpp"
    "${CMAKE_SOURCE_DIR}/src/transport/arrow_ipc/schema_compare.cpp"
    "${CMAKE_SOURCE_DIR}/src/transport/arrow_ipc/schema_cache_key.cpp"
    "${CMAKE_SOURCE_DIR}/src/aws/endpoint_validation.cpp"
    "${CMAKE_SOURCE_DIR}/src/aws/result_output.cpp")
target_include_directories(fed_security_tests PRIVATE "${CMAKE_SOURCE_DIR}/src")
target_compile_options(fed_security_tests PRIVATE ${FEDERATION_WARNING_FLAGS})
federation_add_test(fed_security_tests)

add_executable(fed_log_redaction_tests
    "${CMAKE_SOURCE_DIR}/test/security/logging_redaction_tests.cpp"
    "${CMAKE_SOURCE_DIR}/src/diagnostics/log_redaction.cpp")
target_include_directories(fed_log_redaction_tests PRIVATE "${CMAKE_SOURCE_DIR}/src")
target_compile_options(fed_log_redaction_tests PRIVATE ${FEDERATION_WARNING_FLAGS})
federation_add_test(fed_log_redaction_tests)

add_test(NAME fed_cmake_version_from_path
    COMMAND "${CMAKE_COMMAND}" -P "${CMAKE_SOURCE_DIR}/test/cmake/version_from_path_test.cmake")
set_tests_properties(fed_cmake_version_from_path PROPERTIES LABELS federation_gate TIMEOUT ${FEDERATION_TEST_TIMEOUT})
