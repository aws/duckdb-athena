# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

set(FED_NANOARROW_SOURCES
    common/utils.c
    common/schema.c
    common/array.c
    common/array_stream.c
    ipc/codecs.c
    ipc/decoder.c
    ipc/encoder.c
    ipc/reader.c
    ipc/writer.c)
set(FED_FLATCC_RUNTIME_SOURCES builder.c emitter.c verifier.c refmap.c)

function(fed_nanoarrow_source_tree root out_var)
    if(root STREQUAL "")
        message(FATAL_ERROR "Athena build: NANOARROW_SOURCE_DIR is empty; pass a nanoarrow source tree or leave it unset for the vendored copy")
    endif()
    get_filename_component(root "${root}" ABSOLUTE BASE_DIR "${CMAKE_SOURCE_DIR}")
    foreach(candidate "${root}" "${root}/third-party-src")
        if(EXISTS "${candidate}/src/nanoarrow/nanoarrow.h")
            set(${out_var} "${candidate}" PARENT_SCOPE)
            return()
        endif()
    endforeach()
    message(FATAL_ERROR
        "Athena build: '${root}' is not a nanoarrow source tree: expected src/nanoarrow/nanoarrow.h under it or "
        "under its third-party-src/. Pass -DNANOARROW_SOURCE_DIR=<tree> or leave it unset to build "
        "the vendored copy under src/third_party/nanoarrow.")
endfunction()

function(fed_nanoarrow_config_header tree out_dir)
    file(STRINGS "${tree}/CMakeLists.txt" version_line
         REGEX "set\\(NANOARROW_VERSION \"[0-9]+\\.[0-9]+\\.[0-9]+")
    string(REGEX MATCH "[0-9]+\\.[0-9]+\\.[0-9]+" NANOARROW_VERSION "${version_line}")
    if(NOT NANOARROW_VERSION)
        message(FATAL_ERROR "Athena build: could not read NANOARROW_VERSION from ${tree}/CMakeLists.txt")
    endif()
    string(REPLACE "." ";" version_parts "${NANOARROW_VERSION}")
    list(GET version_parts 0 NANOARROW_VERSION_MAJOR)
    list(GET version_parts 1 NANOARROW_VERSION_MINOR)
    list(GET version_parts 2 NANOARROW_VERSION_PATCH)
    set(NANOARROW_NAMESPACE_DEFINE "// #define NANOARROW_NAMESPACE YourNamespaceHere")
    configure_file("${tree}/src/nanoarrow/nanoarrow_config.h.in" "${out_dir}/nanoarrow/nanoarrow_config.h" @ONLY)
    set(NANOARROW_VERSION "${NANOARROW_VERSION}" PARENT_SCOPE)
endfunction()

function(fed_add_nanoarrow target tree zstd_include_dir)
    set(src "${tree}/src/nanoarrow")
    set(flatcc "${tree}/thirdparty/flatcc")
    set(include_dirs "${tree}/src")
    if(NOT EXISTS "${src}/nanoarrow_config.h")
        set(generated "${CMAKE_CURRENT_BINARY_DIR}/${target}_generated")
        fed_nanoarrow_config_header("${tree}" "${generated}")
        list(APPEND include_dirs "${generated}")
    endif()
    list(TRANSFORM FED_NANOARROW_SOURCES PREPEND "${src}/" OUTPUT_VARIABLE sources)
    list(TRANSFORM FED_FLATCC_RUNTIME_SOURCES PREPEND "${flatcc}/src/runtime/" OUTPUT_VARIABLE runtime_sources)
    add_library(${target} STATIC ${sources} ${runtime_sources})
    set_target_properties(${target} PROPERTIES
        C_STANDARD 11 C_STANDARD_REQUIRED ON POSITION_INDEPENDENT_CODE ON)
    target_include_directories(${target} PUBLIC ${include_dirs})
    target_include_directories(${target} PRIVATE "${flatcc}/include" "${zstd_include_dir}")
    target_compile_definitions(${target} PRIVATE NANOARROW_IPC_WITH_ZSTD)
    set(NANOARROW_INCLUDE_DIRS ${include_dirs} PARENT_SCOPE)
endfunction()
