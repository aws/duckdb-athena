# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

cmake_minimum_required(VERSION 3.15...3.29)
project(AthenaDuckDBExtension CXX C)

set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
if(MSVC AND NOT DEFINED CMAKE_MSVC_RUNTIME_LIBRARY)
    # duckdb_static is built /MT; a default /MD extension fails with LNK2038.
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded")
endif()
if(MSVC AND CMAKE_CONFIGURATION_TYPES)
    # DuckDB is built Release-only on Windows; any other configuration fails
    # late at link with LNK2038 against duckdb_static.
    set(CMAKE_CONFIGURATION_TYPES "Release" CACHE STRING "" FORCE)
endif()

if(NOT DEFINED DUCKDB_SOURCE_DIR)
    message(FATAL_ERROR "Athena build: DUCKDB_SOURCE_DIR is not set. Pass -DDUCKDB_SOURCE_DIR=<path> to a built DuckDB source "
                        "tree.")
endif()

set(DUCKDB_BUILD_DIR "${DUCKDB_SOURCE_DIR}/build/shared"
    CACHE PATH "DuckDB build directory (static libraries on Windows, shared lib elsewhere)")

option(FEDERATION_STATIC_BUILD
    "Statically link DuckDB on Linux (Windows always uses static linking)"
    OFF)

if(NOT EXISTS "${DUCKDB_SOURCE_DIR}/src/include/duckdb.hpp")
    message(FATAL_ERROR "Athena build: DUCKDB_SOURCE_DIR '${DUCKDB_SOURCE_DIR}' is not a DuckDB source tree. Set "
                        "-DDUCKDB_SOURCE_DIR=<path> to the DuckDB checkout.")
endif()

if(NOT EXISTS "${DUCKDB_BUILD_DIR}/src/libduckdb.so" AND NOT EXISTS "${DUCKDB_BUILD_DIR}/DuckDBConfig.cmake")
    message(FATAL_ERROR "Athena build: DuckDB is not built at '${DUCKDB_BUILD_DIR}'. Run make reldebug in the DuckDB source "
                        "tree first.")
endif()

find_package(DuckDB REQUIRED CONFIG
    PATHS "${DUCKDB_BUILD_DIR}"
    NO_DEFAULT_PATH)

function(fed_check_duckdb_api header marker definition)
    if(NOT EXISTS "${DUCKDB_SOURCE_DIR}/src/include/${header}")
        get_filename_component(fed_check_dir "${DUCKDB_SOURCE_DIR}/src/include/${header}" DIRECTORY)
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${fed_check_dir}")
        message(STATUS "Athena build: engine API ${definition} = no, ${header} absent")
        return()
    endif()
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${DUCKDB_SOURCE_DIR}/src/include/${header}")
    file(READ "${DUCKDB_SOURCE_DIR}/src/include/${header}" fed_check_content)
    string(FIND "${fed_check_content}" "${marker}" fed_check_hit)
    if(NOT fed_check_hit EQUAL -1)
        add_compile_definitions(${definition})
        message(STATUS "Athena build: engine API ${definition} = yes")
    else()
        message(STATUS "Athena build: engine API ${definition} = no")
    endif()
endfunction()
set(FEDERATION_DUCKDB_API_CHECKS
    "duckdb/function/table/arrow.hpp|struct ArrowScanFactory|FEDERATION_DUCKDB_ARROW_SCAN_FACTORY"
    "duckdb/function/table_function.hpp|class BoundTableFunction|FEDERATION_DUCKDB_BOUND_TABLE_FUNCTION"
    "duckdb/function/table_function.hpp|get_table_entry|FEDERATION_DUCKDB_TABLE_ENTRY_HOOK"
    "duckdb/parser/parser.hpp|GetBuiltinParser|FEDERATION_DUCKDB_PARSER_BUILTIN"
    "duckdb/parser/parser.hpp|Parser(ClientContext|FEDERATION_DUCKDB_PARSER_CONTEXT"
    "duckdb/parser/parser.hpp|static ColumnList ParseColumnList|FEDERATION_DUCKDB_STATIC_PARSE_COLUMN_LIST"
    "duckdb/parser/parser_options.hpp|static ParserOptions Builtin|FEDERATION_DUCKDB_PARSER_OPTIONS_BUILTIN"
    "duckdb/parser/parser_options.hpp|heap_based_parser|FEDERATION_DUCKDB_HEAP_BASED_PARSER"
    "duckdb/parser/parsed_data/create_view_info.hpp|ParseSelect(Parser|FEDERATION_DUCKDB_PARSESELECT_TAKES_PARSER"
    "duckdb/catalog/catalog.hpp|GetSchemasForScan|FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN"
    "duckdb/function/table/system_catalog_scanner.hpp|struct SystemCatalogScannerData|FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA"
    "duckdb/function/table/system_catalog_scanner.hpp|struct SystemCatalogIdentityColumns|FEDERATION_DUCKDB_SCHEMAS_PUSHDOWN"
    "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp|SchemaScanInfo|FEDERATION_DUCKDB_SCHEMA_SCAN_INFO"
    "duckdb/common/file_opener.hpp|OpenFileInfo file_p|FEDERATION_DUCKDB_FILE_OPENER_INFO_FILE"
    "duckdb/logging/log_sink.hpp|class LogSink|FEDERATION_DUCKDB_LOG_SINK")
foreach(check IN LISTS FEDERATION_DUCKDB_API_CHECKS)
    string(REGEX MATCH "^([^|]+)\\|([^|]+)\\|([^|]+)$" fed_check_row "${check}")
    if("${fed_check_row}" STREQUAL "")
        message(FATAL_ERROR "Athena build: FEDERATION_DUCKDB_API_CHECKS row is not header|marker|definition: ${check}")
    endif()
    fed_check_duckdb_api("${CMAKE_MATCH_1}" "${CMAKE_MATCH_2}" "${CMAKE_MATCH_3}")
endforeach()

set(FEDERATION_DUCKDB_STATIC_LIBS duckdb_static)
if(TARGET dummy_static_extension_loader)
    list(APPEND FEDERATION_DUCKDB_STATIC_LIBS dummy_static_extension_loader)
endif()
function(fed_link_duckdb_engine target linkage)
    if(NOT (WIN32 OR FEDERATION_STATIC_BUILD))
        target_link_libraries(${target} ${linkage} duckdb)
        return()
    endif()
    set(template "${DUCKDB_SOURCE_DIR}/extension/loader/static_extension_loader.c.in")
    set(names "")
    if(EXISTS "${template}")
        set(names httplib loadable_extensions ${DuckDB_EXTENSIONS})
    else()
        message(STATUS "Athena build: ${target} links duckdb_static alone, this DuckDB has no static extension loader template")
    endif()
    set(LINK_EXTENSION_LIST "")
    set(DESCRIBE_DECLARATIONS "")
    set(DESCRIBE_REGISTRATIONS "")
    set(missing "")
    foreach(name IN LISTS names)
        set(properties "")
        if(TARGET ${name}_extension)
            set(library ${name}_extension)
        elseif(TARGET duckdb_${name})
            set(library duckdb_${name})
        else()
            set(library "")
        endif()
        if(library)
            set(properties IMPORTED_LOCATION)
            get_target_property(configurations ${library} IMPORTED_CONFIGURATIONS)
            if(configurations)
                foreach(configuration IN LISTS configurations)
                    list(PREPEND properties IMPORTED_LOCATION_${configuration})
                endforeach()
            endif()
        endif()
        set(archive "")
        foreach(property IN LISTS properties)
            get_target_property(candidate ${library} ${property})
            if(candidate AND EXISTS "${candidate}")
                set(archive "${candidate}")
                break()
            endif()
        endforeach()
        if(NOT archive)
            message(STATUS "Athena build: ${target} runs without ${name}, DuckDB did not export or build it")
            if(name IN_LIST DuckDB_EXTENSIONS)
                list(APPEND missing ${name})
            endif()
            continue()
        endif()
        target_link_libraries(${target} ${linkage} ${library})
        string(APPEND LINK_EXTENSION_LIST " ${name}")
        string(APPEND DESCRIBE_DECLARATIONS
            "int32_t duckdb_extension_${name}_describe(duckdb_extension_descriptor *descriptor);\n")
        string(APPEND DESCRIBE_REGISTRATIONS
            "\tif (duckdb_register_static_extension(duckdb_extension_${name}_describe) != 0) {\n\t\tresult = 1;\n\t}\n")
    endforeach()
    target_link_libraries(${target} ${linkage} ${FEDERATION_DUCKDB_STATIC_LIBS})
    if(WIN32)
        target_link_options(${target} ${linkage} /ignore:4217 /ignore:4286)
    endif()
    if(missing)
        list(JOIN missing ", " missing)
        message(STATUS "Athena build: ${target} links duckdb_static without ${missing}, so the suites that need them fail: build DuckDB's duckdb target first or configure with -DBUILD_TESTING=OFF")
    endif()
    if(LINK_EXTENSION_LIST STREQUAL "")
        return()
    endif()
    set(loader "${CMAKE_CURRENT_BINARY_DIR}/${target}_static_extension_loader.c")
    configure_file("${template}" "${loader}" @ONLY)
    target_sources(${target} PRIVATE "${loader}"
        "${DUCKDB_SOURCE_DIR}/extension/loader/static_extension_autoregister.cpp")
endfunction()

option(TREAT_WARNINGS_AS_ERRORS "Promote every warning to an error" ON)
if(NOT MSVC)
    set(FEDERATION_WARNING_FLAGS -Wall -Wunused -Wnarrowing -pedantic -Werror=vla
                                 -Werror=deprecated-declarations)
    if(TREAT_WARNINGS_AS_ERRORS)
        list(APPEND FEDERATION_WARNING_FLAGS -Werror)
    endif()
else()
    set(FEDERATION_WARNING_FLAGS "")
    if(TREAT_WARNINGS_AS_ERRORS)
        list(APPEND FEDERATION_WARNING_FLAGS /WX)
    endif()
endif()

# --- clang-format on build ---------------------------------------------------------
# AUTO formats a writable git checkout in place and stays off on consumed source trees
# (consumed copies have no .git and are read-only). CHECK is the gate: the build fails on
# any formatting diff. The clang-format major version is pinned in .clang-format-version;
# FIX silently steps aside when the pinned tool is missing, CHECK refuses to run without it.
set(FEDERATION_FORMAT "AUTO" CACHE STRING
    "clang-format on build: AUTO (FIX in a git checkout, OFF elsewhere), FIX (format in place), CHECK (fail on diff), OFF")
set_property(CACHE FEDERATION_FORMAT PROPERTY STRINGS AUTO FIX CHECK OFF)

set(FEDERATION_FORMAT_MODE "${FEDERATION_FORMAT}")
if(FEDERATION_FORMAT_MODE STREQUAL "AUTO")
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/.git")
        set(FEDERATION_FORMAT_MODE "FIX")
    else()
        set(FEDERATION_FORMAT_MODE "OFF")
    endif()
endif()

if(NOT FEDERATION_FORMAT_MODE STREQUAL "OFF")
    file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/.clang-format-version"
        FEDERATION_CLANG_FORMAT_PIN LIMIT_COUNT 1)
    find_program(FEDERATION_CLANG_FORMAT clang-format)
    set(fed_format_problem "")
    if(NOT FEDERATION_CLANG_FORMAT)
        set(fed_format_problem "clang-format was not found on PATH")
    else()
        execute_process(COMMAND "${FEDERATION_CLANG_FORMAT}" --version
            OUTPUT_VARIABLE fed_format_version
            OUTPUT_STRIP_TRAILING_WHITESPACE)
        string(REGEX MATCH "version ([0-9]+)\\." fed_format_unused "${fed_format_version}")
        if(NOT CMAKE_MATCH_1 STREQUAL FEDERATION_CLANG_FORMAT_PIN)
            set(fed_format_problem
                "${FEDERATION_CLANG_FORMAT} is major version '${CMAKE_MATCH_1}', but .clang-format-version pins ${FEDERATION_CLANG_FORMAT_PIN}")
        endif()
    endif()
    if(fed_format_problem)
        if(FEDERATION_FORMAT_MODE STREQUAL "CHECK")
            message(FATAL_ERROR "Athena build: FEDERATION_FORMAT=CHECK needs the pinned clang-format: ${fed_format_problem}")
        endif()
        message(WARNING "Athena build: clang-format on build is disabled: ${fed_format_problem}")
        set(FEDERATION_FORMAT_MODE "OFF")
    endif()
endif()

if(NOT FEDERATION_FORMAT_MODE STREQUAL "OFF")
    # The run is stamped: an untouched tree does not re-run the formatter. The
    # CONFIGURE_DEPENDS glob keeps newly added files reconfigure-free, and the
    # stamp is touched only after a successful FIX/CHECK run, so a reformat or a
    # failed CHECK re-runs on the next build.
    set(SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
    set(FORMAT_GLOB_ARGS CONFIGURE_DEPENDS)
    include(cmake/format_sources.cmake)
    unset(FORMAT_GLOB_ARGS)
    unset(SOURCE_DIR)
    set(fed_format_stamp "${CMAKE_CURRENT_BINARY_DIR}/clang_format.stamp")
    add_custom_command(
        OUTPUT "${fed_format_stamp}"
        COMMAND "${CMAKE_COMMAND}"
            -DMODE=${FEDERATION_FORMAT_MODE}
            "-DCLANG_FORMAT=${FEDERATION_CLANG_FORMAT}"
            "-DSOURCE_DIR=${CMAKE_CURRENT_SOURCE_DIR}"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/format.cmake"
        COMMAND "${CMAKE_COMMAND}" -E touch "${fed_format_stamp}"
        DEPENDS ${format_files}
            "${CMAKE_CURRENT_SOURCE_DIR}/.clang-format"
            "${CMAKE_CURRENT_SOURCE_DIR}/.clang-format-version"
            "${CMAKE_CURRENT_SOURCE_DIR}/cmake/format.cmake"
            "${CMAKE_CURRENT_SOURCE_DIR}/cmake/format_sources.cmake"
        COMMENT "clang-format ${FEDERATION_FORMAT_MODE} over src/, test/")
    add_custom_target(clang_format DEPENDS "${fed_format_stamp}")
endif()

option(FEDERATION_COVERAGE
    "Instrument every target for gcov line coverage and add the `coverage` gate target (GCC only)"
    OFF)
set(FEDERATION_COVERAGE_THRESHOLD 90 CACHE STRING
    "Minimum line coverage (percent) over the production sources that the `coverage` target enforces")
if(FEDERATION_COVERAGE)
    # GCC only: the gate reads the notes with the gcov next to the compiler, and Clang's notes need
    # llvm-cov gcov instead.
    # --coverage reaches the C sources too (nanoarrow, the zstd shim), so both compilers must be GCC.
    if(NOT CMAKE_CXX_COMPILER_ID STREQUAL "GNU" OR NOT CMAKE_C_COMPILER_ID STREQUAL "GNU")
        message(FATAL_ERROR "Athena build: FEDERATION_COVERAGE needs GCC and its gcov for C and C++, found "
                            "${CMAKE_C_COMPILER_ID}/${CMAKE_CXX_COMPILER_ID}")
    endif()
    # Applied directory-wide before any target exists, so the object libraries the extension and the unit
    # tests share are instrumented identically. -O0 keeps line attribution exact.
    add_compile_options(--coverage -O0)
    add_link_options(--coverage)
endif()

option(FEDERATION_SANITIZE
    "Build every target with AddressSanitizer, UndefinedBehaviorSanitizer and libFuzzer coverage instrumentation, and add the test/fuzz harnesses (Clang only)"
    OFF)
set(FEDERATION_FUZZ_SECONDS 60 CACHE STRING
    "Seconds each libFuzzer harness under test/fuzz runs when CTest runs the federation_fuzz label")
if(FEDERATION_SANITIZE)
    if(NOT CMAKE_C_COMPILER_ID STREQUAL "Clang" OR NOT CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
        message(FATAL_ERROR "Athena build: FEDERATION_SANITIZE needs Clang for C and C++, which ships libFuzzer, found "
                            "${CMAKE_C_COMPILER_ID}/${CMAKE_CXX_COMPILER_ID}")
    endif()
    if(FEDERATION_STATIC_BUILD)
        message(FATAL_ERROR "Athena build: FEDERATION_SANITIZE cannot be combined with FEDERATION_STATIC_BUILD: the sanitizer "
                            "runtimes resolve from the loading executable, which a -Wl,--no-undefined link does not allow. Turn "
                            "one of them off.")
    endif()
    if(NOT FEDERATION_FUZZ_SECONDS MATCHES "^[1-9][0-9]*$")
        message(FATAL_ERROR "Athena build: FEDERATION_FUZZ_SECONDS must be a whole number of seconds, 1 or more, got "
                            "'${FEDERATION_FUZZ_SECONDS}'")
    endif()
    add_compile_options(-fsanitize=address,undefined,fuzzer-no-link -fno-sanitize-recover=undefined
                        -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
    get_filename_component(fed_compiler_dir "${CMAKE_CXX_COMPILER}" DIRECTORY)
    find_program(FEDERATION_SYMBOLIZER NAMES llvm-symbolizer HINTS "${fed_compiler_dir}" NO_DEFAULT_PATH)
    find_program(FEDERATION_SYMBOLIZER NAMES llvm-symbolizer)
    set(FEDERATION_SANITIZER_ENVIRONMENT
        "ASAN_OPTIONS=detect_stack_use_after_return=1:strict_string_checks=1:check_initialization_order=1"
        "UBSAN_OPTIONS=print_stacktrace=1")
    if(FEDERATION_SYMBOLIZER)
        list(APPEND FEDERATION_SANITIZER_ENVIRONMENT "ASAN_SYMBOLIZER_PATH=${FEDERATION_SYMBOLIZER}")
    else()
        message(WARNING "Athena build: no llvm-symbolizer beside ${CMAKE_CXX_COMPILER} or on PATH, so sanitizer reports show "
                        "addresses only")
    endif()
endif()

set(ZSTD_SHIM_DIR "${CMAKE_CURRENT_SOURCE_DIR}/src/third_party/zstd_shim")

include(cmake/nanoarrow.cmake)
if(DEFINED NANOARROW_SOURCE_DIR)
    fed_nanoarrow_source_tree("${NANOARROW_SOURCE_DIR}" NANOARROW_SOURCE_TREE)
else()
    fed_nanoarrow_source_tree("${CMAKE_CURRENT_SOURCE_DIR}/src/third_party/nanoarrow" NANOARROW_SOURCE_TREE)
endif()
fed_add_nanoarrow(nanoarrow "${NANOARROW_SOURCE_TREE}" "${ZSTD_SHIM_DIR}/include")
message(STATUS "Athena build: nanoarrow      = in-tree from ${NANOARROW_SOURCE_TREE}")

set(DUCKDB_INCLUDES
    ${DuckDB_INCLUDE_DIRS}                              # duckdb.hpp + src/include
    "${DUCKDB_SOURCE_DIR}/src/include"                  # internal headers (catalog, parser, …)
    "${DUCKDB_SOURCE_DIR}/third_party/fmt/include"
    "${DUCKDB_SOURCE_DIR}/third_party/yyjson/include"   # bundled yyjson (schema discovery)
    "${DUCKDB_SOURCE_DIR}/third_party/utf8proc/include"
    "${NANOARROW_INCLUDE_DIRS}"                        # nanoarrow + IPC public headers (in-tree)
    "${ZSTD_SHIM_DIR}/include"                          # <zstd.h> shim for nanoarrow_ipc.c
)

# Object libraries need the same extension ABI defines as the final MODULE.
function(fed_configure_object_library target)
    target_include_directories(${target} PRIVATE "${CMAKE_SOURCE_DIR}/src")
    target_include_directories(${target} SYSTEM PRIVATE ${DUCKDB_INCLUDES})
    target_compile_options(${target} PRIVATE ${FEDERATION_WARNING_FLAGS})
    target_compile_definitions(${target} PRIVATE
        DUCKDB_EXTENSION_MAIN
        DUCKDB_BUILD_LOADABLE_EXTENSION)
    set_target_properties(${target} PROPERTIES CXX_VISIBILITY_PRESET hidden)
    if(FEDERATION_STATIC_BUILD AND NOT WIN32)
        target_compile_options(${target} PRIVATE -ffunction-sections -fdata-sections)
    endif()
endfunction()

function(fed_configure_module target output_name)
    set_target_properties(${target} PROPERTIES
        OUTPUT_NAME   ${output_name}
        PREFIX        ""
        SUFFIX        ".duckdb_extension"
        CXX_VISIBILITY_PRESET hidden)
    target_compile_definitions(${target} PRIVATE
        DUCKDB_EXTENSION_MAIN
        DUCKDB_BUILD_LOADABLE_EXTENSION)
    target_include_directories(${target} PRIVATE "${CMAKE_SOURCE_DIR}/src")
    target_include_directories(${target} SYSTEM PRIVATE ${DUCKDB_INCLUDES})
    target_compile_options(${target} PRIVATE ${FEDERATION_WARNING_FLAGS})
    # Never link libduckdb.so/duckdb.dll into a loadable extension: two globally
    # visible copies of the duckdb:: symbols resolve unpredictably at load time.
    if(WIN32)
        # Match DuckDB's Windows extension build: the DLL omits catalog internals.
        # duckdb_static also contains the private zstd and yyjson implementations.
        target_link_libraries(${target} PRIVATE ${FEDERATION_DUCKDB_STATIC_LIBS})
        # Static linking satisfies DUCKDB_API dllimport references by design;
        # LNK4217/LNK4286 fire for every such symbol and would bury real warnings.
        target_link_options(${target} PRIVATE /ignore:4217 /ignore:4286)
    elseif(FEDERATION_STATIC_BUILD)
        if(APPLE)
            message(FATAL_ERROR "Athena build: FEDERATION_STATIC_BUILD has only been exercised on Linux")
        endif()
        target_compile_options(${target} PRIVATE -ffunction-sections -fdata-sections)
        # --exclude-libs,ALL demotes every symbol taken from a static archive to local binding, so
        # the extension's private DuckDB copy cannot be seen from outside it.
        target_link_libraries(${target} PRIVATE ${FEDERATION_DUCKDB_STATIC_LIBS})
        target_link_options(${target} PRIVATE
            -Wl,--gc-sections
            -Wl,--exclude-libs,ALL
            -Wl,--no-undefined)
    elseif(NOT APPLE)
        target_link_options(${target} PRIVATE -Wl,--allow-shlib-undefined)
    endif()
    if(APPLE)
        # macOS: don't link against the system DuckDB; symbols come from the host process
        target_link_options(${target} PRIVATE -undefined dynamic_lookup)
    endif()
    install(TARGETS ${target} LIBRARY DESTINATION lib/duckdb/extensions)
endfunction()

file(GLOB_RECURSE FED_SRC_SOURCES CONFIGURE_DEPENDS "${CMAKE_SOURCE_DIR}/src/*.cpp")
list(FILTER FED_SRC_SOURCES EXCLUDE REGEX "/third_party/|/module_entry\\.cpp$")
add_library(fed_shared OBJECT ${FED_SRC_SOURCES})
fed_configure_object_library(fed_shared)

# C-linkage adapters let nanoarrow use DuckDB's namespaced zstd.
set(FED_THIRD_PARTY_SOURCES
    "${CMAKE_SOURCE_DIR}/src/third_party/zstd_shim/zstd_shim.cpp"
)

add_library(fed_shared_third_party OBJECT ${FED_THIRD_PARTY_SOURCES})
target_include_directories(fed_shared_third_party SYSTEM PRIVATE ${DUCKDB_INCLUDES})
set_target_properties(fed_shared_third_party PROPERTIES CXX_VISIBILITY_PRESET hidden)
if(FEDERATION_STATIC_BUILD AND NOT WIN32)
    target_compile_options(fed_shared_third_party PRIVATE -ffunction-sections -fdata-sections)
endif()

include(CTest)
set(FEDERATION_TEST_TIMEOUT 600 CACHE STRING "CTest TIMEOUT (seconds) for every test federation_add_test() registers")
if(NOT FEDERATION_TEST_TIMEOUT MATCHES "^[1-9][0-9]*$")
    message(FATAL_ERROR "Athena build: FEDERATION_TEST_TIMEOUT must be a whole number of seconds, 1 or more, got "
                        "'${FEDERATION_TEST_TIMEOUT}'")
endif()
# Registers a test executable with CTest under the label the `coverage` target runs, and makes it a
# dependency of that target, so the set the gate builds and the set it runs cannot drift apart.
function(federation_add_test target)
    set(shard_count 1)
    if(ARGC GREATER 1)
        set(shard_count "${ARGV1}")
    endif()
    math(EXPR last_shard "${shard_count} - 1")
    foreach(shard RANGE 0 ${last_shard})
        set(test_name "${target}")
        if(shard_count GREATER 1)
            set(test_name "${target}_shard_${shard}")
        endif()
        add_test(NAME ${test_name} COMMAND ${target})
        set_tests_properties(${test_name} PROPERTIES LABELS federation_gate TIMEOUT ${FEDERATION_TEST_TIMEOUT})
        if(FEDERATION_SANITIZER_ENVIRONMENT)
            set_tests_properties(${test_name} PROPERTIES ENVIRONMENT "${FEDERATION_SANITIZER_ENVIRONMENT}")
        endif()
        set_property(TEST ${test_name} APPEND PROPERTY ENVIRONMENT
            "FEDTEST_SHARD_COUNT=${shard_count}" "FEDTEST_SHARD_INDEX=${shard}")
    endforeach()
    set_property(GLOBAL APPEND PROPERTY FEDERATION_TEST_TARGETS ${target})
endfunction()
set(FED_EXTENSION_OBJECTS
    $<TARGET_OBJECTS:fed_shared>
    $<TARGET_OBJECTS:fed_shared_third_party>)
if(FEDERATION_SANITIZE AND NOT BUILD_TESTING)
    message(FATAL_ERROR "Athena build: FEDERATION_SANITIZE needs BUILD_TESTING=ON, since the sanitizer build runs the unit "
                        "tests and the test/fuzz harnesses")
endif()
if(BUILD_TESTING)
    add_subdirectory(test/athena)
    add_subdirectory(test/unit)
    if(FEDERATION_SANITIZE)
        add_subdirectory(test/fuzz)
    endif()
endif()

if(FEDERATION_COVERAGE)
    if(NOT BUILD_TESTING)
        message(FATAL_ERROR "Athena build: FEDERATION_COVERAGE needs BUILD_TESTING=ON, since the gate measures what the tests run")
    endif()
    # The coverage target passes ctest --no-tests=error (CTest 3.17+) so an empty label set fails the gate
    # rather than passing it. Only coverage needs it, so the project minimum stays where it is.
    if(CMAKE_VERSION VERSION_LESS 3.17)
        message(FATAL_ERROR "Athena build: FEDERATION_COVERAGE needs CMake 3.17 or later, found ${CMAKE_VERSION}")
    endif()
    if(NOT FEDERATION_COVERAGE_THRESHOLD MATCHES "^[0-9]+(\\.[0-9]+)?$"
       OR FEDERATION_COVERAGE_THRESHOLD LESS 1 OR FEDERATION_COVERAGE_THRESHOLD GREATER 100)
        message(FATAL_ERROR "Athena build: FEDERATION_COVERAGE_THRESHOLD must be a percentage from 1 to 100, got "
                            "'${FEDERATION_COVERAGE_THRESHOLD}'")
    endif()
    # The gcov that matches the compiler: a mismatched gcov cannot read the .gcno/.gcda format.
    get_filename_component(FEDERATION_COMPILER_DIR "${CMAKE_CXX_COMPILER}" DIRECTORY)
    find_program(FEDERATION_GCOV NAMES gcov HINTS "${FEDERATION_COMPILER_DIR}" NO_DEFAULT_PATH)
    find_program(FEDERATION_GCOV NAMES gcov)
    if(NOT FEDERATION_GCOV)
        message(FATAL_ERROR "Athena build: FEDERATION_COVERAGE found no gcov next to ${CMAKE_CXX_COMPILER} or on PATH")
    endif()
    # Clears stale counters, runs every federation_add_test() test, then fails the build below the threshold.
    # Defined after every add_subdirectory that registers tests: the dependency list below is read here,
    # so a federation_add_test() further down would be run by CTest without being built first.
    add_custom_target(coverage
        COMMAND find "${CMAKE_BINARY_DIR}" -name "*.gcda" -delete
        COMMAND "${CMAKE_CTEST_COMMAND}" --output-on-failure --no-tests=error -L "^federation_gate$"
        COMMAND bash "${CMAKE_SOURCE_DIR}/test/coverage/coverage_gate.sh"
                --build-dir "${CMAKE_BINARY_DIR}"
                --source-dir "${CMAKE_SOURCE_DIR}"
                --gcov "${FEDERATION_GCOV}"
                --threshold "${FEDERATION_COVERAGE_THRESHOLD}"
        WORKING_DIRECTORY "${CMAKE_BINARY_DIR}"
        VERBATIM
        USES_TERMINAL
        COMMENT "Running unit tests and enforcing ${FEDERATION_COVERAGE_THRESHOLD}% line coverage")
    get_property(FEDERATION_TEST_TARGETS GLOBAL PROPERTY FEDERATION_TEST_TARGETS)
    # The extension itself too, so every object library it links is compiled (and has .gcno files) even
    # if the FED_EXTENSION_OBJECTS list misses one; the gate then counts it instead of losing it.
    add_dependencies(coverage ${FEDERATION_TEST_TARGETS} athena_loadable_extension)
    message(STATUS "Athena build: coverage      = ON, gate ${FEDERATION_COVERAGE_THRESHOLD}% via ${FEDERATION_GCOV}")
endif()

add_library(athena_loadable_extension MODULE
    src/engine/module_entry.cpp
    $<TARGET_OBJECTS:fed_shared>
    $<TARGET_OBJECTS:fed_shared_third_party>
)
fed_configure_module(athena_loadable_extension athena)

# DUCKDB_CPP_EXTENSION_ENTRY exports athena_duckdb_cpp_init, including on Windows.
# Do not request the obsolete athena_init/athena_version exports.
target_link_libraries(athena_loadable_extension PRIVATE nanoarrow)

include(cmake/extension_metadata.cmake)
fed_stamp_extension_metadata(athena_loadable_extension FEDERATION_METADATA_SUMMARY)

add_custom_command(TARGET athena_loadable_extension POST_BUILD
    COMMAND "${CMAKE_COMMAND}"
        "-DARTIFACT=$<TARGET_FILE:athena_loadable_extension>"
        "-DCONFIG=$<CONFIG>"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/refuse_test_escape.cmake"
    VERBATIM)

if(TARGET clang_format)
    # Formatting runs before any package object compiles so a normal build always
    # builds the formatted tree. fed_shared_third_party only compiles vendored code
    # the formatter skips, so it carries no dependency.
    add_dependencies(fed_shared clang_format)
    add_dependencies(athena_loadable_extension clang_format)
endif()

message(STATUS "Athena build: DuckDB source  = ${DUCKDB_SOURCE_DIR}")
message(STATUS "Athena build: clang-format   = ${FEDERATION_FORMAT_MODE}")
message(STATUS "Athena build: DuckDB build   = ${DUCKDB_BUILD_DIR}")
message(STATUS "Athena build: DuckDB headers = ${DuckDB_INCLUDE_DIRS}")
message(STATUS "Athena build: artifact       = athena.duckdb_extension")
message(STATUS "Athena build: footer         = ${FEDERATION_METADATA_SUMMARY}")
if(FEDERATION_STATIC_BUILD OR WIN32)
    message(STATUS "Athena build: link mode     = static, self-contained")
else()
    message(STATUS "Athena build: link mode     = host-resolved, needs an exporting host")
endif()
if(FEDERATION_SANITIZE)
    message(STATUS "Athena build: sanitize      = address,undefined with libFuzzer harnesses, ${FEDERATION_FUZZ_SECONDS} "
                   "s each under the federation_fuzz label, symbolizer ${FEDERATION_SYMBOLIZER}")
endif()
if(TREAT_WARNINGS_AS_ERRORS)
    message(STATUS "Athena build: warnings      = ${FEDERATION_WARNING_FLAGS}")
else()
    message(STATUS "Athena build: warnings      = ${FEDERATION_WARNING_FLAGS}, add -DTREAT_WARNINGS_AS_ERRORS=ON for "
                   "warnings as errors")
endif()
