# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

cmake_minimum_required(VERSION 3.15)
include("${CMAKE_CURRENT_LIST_DIR}/nanoarrow.cmake")

get_filename_component(FED_NANOARROW_VENDORED "${CMAKE_CURRENT_LIST_DIR}/../src/third_party/nanoarrow" REALPATH)
set(FED_NANOARROW_PROVENANCE "${FED_NANOARROW_VENDORED}/PROVENANCE.txt")
set(FED_NANOARROW_SCRATCH "$ENV{TMPDIR}")
if(NOT FED_NANOARROW_SCRATCH)
    set(FED_NANOARROW_SCRATCH "$ENV{TEMP}")
endif()
if(NOT FED_NANOARROW_SCRATCH)
    set(FED_NANOARROW_SCRATCH /tmp)
endif()
string(RANDOM LENGTH 12 ALPHABET abcdefghijklmnopqrstuvwxyz0123456789 FED_NANOARROW_RUN)
string(APPEND FED_NANOARROW_SCRATCH "/nanoarrow-vendor-${FED_NANOARROW_RUN}")
set(FED_NANOARROW_HEADERS
    nanoarrow.h
    nanoarrow.hpp
    nanoarrow_ipc.h
    nanoarrow_ipc.hpp
    common/inline_array.h
    common/inline_buffer.h
    common/inline_types.h
    ipc/flatcc_generated.h
    hpp/array_stream.hpp
    hpp/buffer.hpp
    hpp/exception.hpp
    hpp/operators.hpp
    hpp/unique.hpp
    hpp/view.hpp)

function(fed_nanoarrow_provenance key out_var)
    file(STRINGS "${FED_NANOARROW_PROVENANCE}" line REGEX "^${key}: ")
    string(REGEX REPLACE "^${key}: " "" value "${line}")
    if(NOT value)
        message(FATAL_ERROR "Athena build: ${FED_NANOARROW_PROVENANCE} has no '${key}:' line")
    endif()
    set(${out_var} "${value}" PARENT_SCOPE)
endfunction()

function(fed_nanoarrow_pristine_tree tag out_var)
    if(SOURCE)
        get_filename_component(tree "${SOURCE}" REALPATH BASE_DIR "${CMAKE_SOURCE_DIR}")
        if(tree STREQUAL FED_NANOARROW_VENDORED OR NOT EXISTS "${tree}/CMakeLists.txt"
           OR NOT EXISTS "${tree}/src/nanoarrow/nanoarrow.h")
            message(FATAL_ERROR "Athena build: SOURCE must be a checkout of ${tag} with its CMakeLists.txt and src/nanoarrow, "
                                "not '${tree}'")
        endif()
    else()
        fed_nanoarrow_provenance(Repository repository)
        set(tree "${FED_NANOARROW_SCRATCH}/upstream")
        execute_process(COMMAND "${GIT_EXECUTABLE}" -c advice.detachedHead=false clone --quiet --depth 1 --branch "${tag}"
                                -- "${repository}" "${tree}" RESULT_VARIABLE result)
        if(result)
            message(FATAL_ERROR "Athena build: cloning ${tag} from ${repository} failed (${result})")
        endif()
    endif()
    if(EXISTS "${tree}/.git")
        fed_nanoarrow_provenance(Commit commit)
        execute_process(COMMAND "${GIT_EXECUTABLE}" -C "${tree}" rev-parse --verify "HEAD^{commit}"
                        OUTPUT_VARIABLE head OUTPUT_STRIP_TRAILING_WHITESPACE RESULT_VARIABLE head_result)
        execute_process(COMMAND "${GIT_EXECUTABLE}" -C "${tree}" status --porcelain --ignored --
                                CMakeLists.txt LICENSE.txt NOTICE.txt src/nanoarrow thirdparty/flatcc
                        OUTPUT_VARIABLE changes RESULT_VARIABLE status_result)
        if(head_result OR status_result OR NOT head STREQUAL commit OR changes)
            message(FATAL_ERROR "Athena build: '${tree}' must be a checkout of ${commit} (${tag}) with nothing changed, untracked"
                                " or ignored under the copied paths; it is at '${head}' with:\n${changes}")
        endif()
    endif()
    set(${out_var} "${tree}" PARENT_SCOPE)
endfunction()

function(fed_nanoarrow_copy_tree tree dest)
    file(COPY "${tree}/LICENSE.txt" "${tree}/NOTICE.txt" DESTINATION "${dest}")
    foreach(file IN LISTS FED_NANOARROW_HEADERS FED_NANOARROW_SOURCES)
        get_filename_component(subdir "${file}" DIRECTORY)
        file(COPY "${tree}/src/nanoarrow/${file}" DESTINATION "${dest}/src/nanoarrow/${subdir}")
    endforeach()
    foreach(file IN LISTS FED_FLATCC_RUNTIME_SOURCES)
        file(COPY "${tree}/thirdparty/flatcc/src/runtime/${file}" DESTINATION "${dest}/thirdparty/flatcc/src/runtime")
    endforeach()
    file(COPY "${tree}/thirdparty/flatcc/include" "${tree}/thirdparty/flatcc/LICENSE" DESTINATION "${dest}/thirdparty/flatcc")
    fed_nanoarrow_config_header("${tree}" "${dest}/src")
    set(NANOARROW_VERSION "${NANOARROW_VERSION}" PARENT_SCOPE)
endfunction()

function(fed_nanoarrow_apply_patches dest)
    file(STRINGS "${FED_NANOARROW_PROVENANCE}" patches REGEX "^patches/.*\\.patch$")
    file(GLOB present RELATIVE "${FED_NANOARROW_VENDORED}" "${FED_NANOARROW_VENDORED}/patches/*")
    if(NOT patches STREQUAL present)
        message(FATAL_ERROR "Athena build: ${FED_NANOARROW_PROVENANCE} lists '${patches}' but patches/ holds '${present}'")
    endif()
    foreach(patch IN LISTS patches)
        execute_process(COMMAND "${CMAKE_COMMAND}" -E env "GIT_CEILING_DIRECTORIES=${FED_NANOARROW_SCRATCH}"
                                "${GIT_EXECUTABLE}" apply --numstat --apply "${FED_NANOARROW_VENDORED}/${patch}"
                        WORKING_DIRECTORY "${dest}" OUTPUT_VARIABLE applied RESULT_VARIABLE result)
        if(result OR NOT applied)
            message(FATAL_ERROR "Athena build: ${patch} did not apply to ${dest} (${result})")
        endif()
    endforeach()
endfunction()

function(fed_nanoarrow_install built)
    file(GLOB stale RELATIVE "${FED_NANOARROW_VENDORED}" "${FED_NANOARROW_VENDORED}/*")
    list(REMOVE_ITEM stale PROVENANCE.txt patches)
    foreach(entry IN LISTS stale)
        file(REMOVE_RECURSE "${FED_NANOARROW_VENDORED}/${entry}")
    endforeach()
    file(GLOB entries "${built}/*")
    file(COPY ${entries} DESTINATION "${FED_NANOARROW_VENDORED}")
endfunction()

find_package(Git QUIET REQUIRED)
fed_nanoarrow_provenance(Tag tag)
fed_nanoarrow_pristine_tree("${tag}" tree)
set(built "${FED_NANOARROW_SCRATCH}/build")
fed_nanoarrow_copy_tree("${tree}" "${built}")
if(NOT tag MATCHES "-${NANOARROW_VERSION}$")
    message(FATAL_ERROR "Athena build: '${tree}' is nanoarrow ${NANOARROW_VERSION}, not ${tag}")
endif()
fed_nanoarrow_apply_patches("${built}")
if(CHECK)
    file(COPY "${FED_NANOARROW_PROVENANCE}" "${FED_NANOARROW_VENDORED}/patches" DESTINATION "${built}")
    execute_process(COMMAND "${GIT_EXECUTABLE}" diff --no-index --exit-code --stat "${built}" "${FED_NANOARROW_VENDORED}"
                    RESULT_VARIABLE drift)
    if(drift)
        message(FATAL_ERROR "Athena build: ${FED_NANOARROW_VENDORED} differs from ${tag} plus the patches in the files above")
    endif()
    message(STATUS "Athena build: ${FED_NANOARROW_VENDORED} matches ${tag} plus the patches")
else()
    fed_nanoarrow_install("${built}")
    message(STATUS "Athena build: vendored nanoarrow ${NANOARROW_VERSION} from ${tree} into ${FED_NANOARROW_VENDORED}")
endif()
file(REMOVE_RECURSE "${FED_NANOARROW_SCRATCH}")
