# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

add_executable(athena_dialect_tests
    dialect_tests.cpp
    "${CMAKE_SOURCE_DIR}/src/diagnostics/failure.cpp"
    "${CMAKE_SOURCE_DIR}/src/source/dialect/dialect.cpp"
    "${CMAKE_SOURCE_DIR}/src/source/dialect/v4.cpp"
    "${CMAKE_SOURCE_DIR}/src/source/profile.cpp"
    "${CMAKE_SOURCE_DIR}/src/source/type_registry.cpp"
)
target_include_directories(athena_dialect_tests PRIVATE "${CMAKE_SOURCE_DIR}/src")
target_include_directories(athena_dialect_tests SYSTEM PRIVATE ${DUCKDB_INCLUDES})
target_compile_options(athena_dialect_tests PRIVATE ${FEDERATION_WARNING_FLAGS})
fed_link_duckdb_engine(athena_dialect_tests PRIVATE)

federation_add_test(athena_dialect_tests)

add_executable(athena_debug_default_tests
    debug_default_tests.cpp
    $<TARGET_OBJECTS:fed_shared>
    $<TARGET_OBJECTS:fed_shared_third_party>
)
target_include_directories(athena_debug_default_tests PRIVATE "${CMAKE_SOURCE_DIR}/src")
target_include_directories(athena_debug_default_tests SYSTEM PRIVATE ${DUCKDB_INCLUDES})
target_compile_options(athena_debug_default_tests PRIVATE ${FEDERATION_WARNING_FLAGS})
target_link_libraries(athena_debug_default_tests PRIVATE nanoarrow)
fed_link_duckdb_engine(athena_debug_default_tests PRIVATE)

federation_add_test(athena_debug_default_tests)

add_executable(athena_result_source_tests
    result_source_tests.cpp
    $<TARGET_OBJECTS:fed_shared>
    $<TARGET_OBJECTS:fed_shared_third_party>
)
target_include_directories(athena_result_source_tests PRIVATE "${CMAKE_SOURCE_DIR}/src")
target_include_directories(athena_result_source_tests SYSTEM PRIVATE ${DUCKDB_INCLUDES})
target_compile_options(athena_result_source_tests PRIVATE ${FEDERATION_WARNING_FLAGS})
target_link_libraries(athena_result_source_tests PRIVATE nanoarrow)
fed_link_duckdb_engine(athena_result_source_tests PRIVATE)

federation_add_test(athena_result_source_tests)
