# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

option(FEDERATION_STAMP_METADATA
    "Append DuckDB's extension metadata footer to the loadable extension after linking, with DuckDB's own scripts/append_metadata.cmake from DUCKDB_SOURCE_DIR"
    ON)
set(DUCKDB_PLATFORM "" CACHE STRING
    "Platform field of the metadata footer; empty reads DUCKDB_BUILD_DIR/duckdb_platform_out, the output of DuckDB's own duckdb_platform target")
set(DUCKDB_VERSION "" CACHE STRING
    "DuckDB version field of the metadata footer, the engine's extension directory name (a 10-character source id for a -dev engine, else its release tag); empty derives it from the DUCKDB_SOURCE_ID and DUCKDB_VERSION defines compiled into the DUCKDB_BUILD_DIR build")
set(EXTENSION_VERSION "" CACHE STRING
    "Extension version field of the metadata footer; empty uses git describe, else the source package version, else v0.0.1")

function(fed_metadata_check_field name value)
    string(LENGTH "${value}" length)
    if(NOT value MATCHES "^[A-Za-z0-9._+-]+$" OR length GREATER 32)
        message(FATAL_ERROR "Athena build: metadata footer field ${name} '${value}' must be 1 to 32 characters from "
                            "[A-Za-z0-9._+-]")
    endif()
endfunction()

function(fed_metadata_platform platform_var platform_file_var)
    if(NOT "${DUCKDB_PLATFORM}" STREQUAL "")
        set(platform "${DUCKDB_PLATFORM}")
    else()
        set(platform_out "${DUCKDB_BUILD_DIR}/duckdb_platform_out")
        if(NOT EXISTS "${platform_out}")
            message(FATAL_ERROR "Athena build: metadata footer platform file '${platform_out}' was not found. Build DuckDB's duckdb_platform "
                                "target in DUCKDB_BUILD_DIR, pass -DDUCKDB_PLATFORM=<os_arch>, or set "
                                "-DFEDERATION_STAMP_METADATA=OFF.")
        endif()
        file(READ "${platform_out}" platform)
        string(STRIP "${platform}" platform)
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${platform_out}")
    endif()
    if(NOT platform MATCHES "^[a-z0-9_]+$")
        message(FATAL_ERROR "Athena build: metadata footer platform '${platform}' is not a DuckDB platform string such as "
                            "linux_amd64")
    endif()
    list(LENGTH CMAKE_OSX_ARCHITECTURES osx_architecture_count)
    if(APPLE AND osx_architecture_count GREATER 1)
        message(WARNING "Athena build: a universal ${CMAKE_OSX_ARCHITECTURES} artifact carries one platform field "
                        "'${platform}', so DuckDB loads it on that platform only")
    endif()
    set(platform_file "${CMAKE_BINARY_DIR}/duckdb_platform_out")
    file(WRITE "${platform_file}" "${platform}")
    set(${platform_var} "${platform}" PARENT_SCOPE)
    set(${platform_file_var} "${platform_file}" PARENT_SCOPE)
endfunction()

function(fed_metadata_duckdb_version version_var)
    if(NOT "${DUCKDB_VERSION}" STREQUAL "")
        string(TOLOWER "${DUCKDB_VERSION}" explicit_source_id)
        string(LENGTH "${explicit_source_id}" explicit_length)
        if(explicit_source_id MATCHES "^[0-9a-f]+$")
            if(explicit_length LESS 10)
                message(FATAL_ERROR "Athena build: DUCKDB_VERSION '${DUCKDB_VERSION}' looks like a source id but is shorter than 10 "
                                    "characters. Pass the engine's 10-character source id, the commit truncated to 10.")
            endif()
            string(SUBSTRING "${explicit_source_id}" 0 10 explicit_source_id)
            set(${version_var} "${explicit_source_id}" PARENT_SCOPE)
        elseif(DUCKDB_VERSION MATCHES "-dev")
            message(FATAL_ERROR "Athena build: DUCKDB_VERSION '${DUCKDB_VERSION}' is a -dev library version, and such an engine "
                                "compares its 10-character source id. Pass that source id instead.")
        elseif(DUCKDB_VERSION MATCHES "^v")
            set(${version_var} "${DUCKDB_VERSION}" PARENT_SCOPE)
        else()
            set(${version_var} "v${DUCKDB_VERSION}" PARENT_SCOPE)
        endif()
        return()
    endif()
    file(GLOB_RECURSE define_files LIST_DIRECTORIES false "${DUCKDB_BUILD_DIR}/*flags.make")
    file(GLOB ninja_files LIST_DIRECTORIES false
        "${DUCKDB_BUILD_DIR}/build*.ninja" "${DUCKDB_BUILD_DIR}/CMakeFiles/impl-*.ninja")
    list(APPEND define_files ${ninja_files})
    set(source_ids "")
    set(library_versions "")
    foreach(define_file IN LISTS define_files)
        file(STRINGS "${define_file}" source_id_lines REGEX "DUCKDB_SOURCE_ID=")
        file(STRINGS "${define_file}" version_lines REGEX "DUCKDB_VERSION=")
        if(source_id_lines OR version_lines)
            set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${define_file}")
        endif()
        foreach(define_line IN LISTS source_id_lines)
            if(define_line MATCHES "DUCKDB_SOURCE_ID=[^0-9a-fA-F]*([0-9a-fA-F]+)([\\\\\" ]|$)")
                list(APPEND source_ids "${CMAKE_MATCH_1}")
            endif()
        endforeach()
        foreach(define_line IN LISTS version_lines)
            if(define_line MATCHES "DUCKDB_VERSION=[^A-Za-z0-9]*([A-Za-z0-9._+-]+)([\\\\\" ]|$)")
                list(APPEND library_versions "${CMAKE_MATCH_1}")
            endif()
        endforeach()
    endforeach()
    list(REMOVE_DUPLICATES source_ids)
    list(REMOVE_DUPLICATES library_versions)
    list(LENGTH source_ids source_id_count)
    list(LENGTH library_versions library_version_count)
    if(NOT source_id_count EQUAL 1 OR NOT library_version_count EQUAL 1)
        message(FATAL_ERROR "Athena build: the DuckDB build under '${DUCKDB_BUILD_DIR}' defines ${source_id_count} source ids "
                            "[${source_ids}] and ${library_version_count} versions [${library_versions}] where exactly one of "
                            "each was expected. Pass -DDUCKDB_VERSION=<value the engine's extension loader expects> or "
                            "-DFEDERATION_STAMP_METADATA=OFF.")
    endif()
    if(library_versions MATCHES "-dev")
        string(TOLOWER "${source_ids}" version)
        string(SUBSTRING "${version}" 0 10 version)
    elseif(library_versions MATCHES "^v")
        set(version "${library_versions}")
    else()
        set(version "v${library_versions}")
    endif()
    set(${version_var} "${version}" PARENT_SCOPE)
endfunction()

function(fed_metadata_version_from_path path version_var)
    if(path MATCHES "/[^/]+-([0-9]+(\\.[0-9]+)+)(/[^/]+/[^/]+/src)?/?$")
        set(${version_var} "v${CMAKE_MATCH_1}" PARENT_SCOPE)
    else()
        set(${version_var} "" PARENT_SCOPE)
    endif()
endfunction()

function(fed_metadata_extension_version version_var)
    if(NOT "${EXTENSION_VERSION}" STREQUAL "")
        set(${version_var} "${EXTENSION_VERSION}" PARENT_SCOPE)
        return()
    endif()
    set(version "")
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/.git")
        find_package(Git QUIET)
        if(NOT Git_FOUND)
            message(WARNING "Athena build: ${CMAKE_CURRENT_SOURCE_DIR} has .git but git was not found, so the extension version "
                            "falls back to the package path or v0.0.1")
        endif()
        if(Git_FOUND)
            execute_process(
                COMMAND "${GIT_EXECUTABLE}" -C "${CMAKE_CURRENT_SOURCE_DIR}" rev-parse --absolute-git-dir
                RESULT_VARIABLE git_dir_result
                OUTPUT_VARIABLE git_dir
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET)
            execute_process(
                COMMAND "${GIT_EXECUTABLE}" -C "${CMAKE_CURRENT_SOURCE_DIR}" symbolic-ref -q HEAD
                RESULT_VARIABLE head_ref_result
                OUTPUT_VARIABLE head_ref
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET)
            if(git_dir_result EQUAL 0)
                set(common_dir "${git_dir}")
                if(EXISTS "${git_dir}/commondir")
                    file(READ "${git_dir}/commondir" common_dir)
                    string(STRIP "${common_dir}" common_dir)
                    if(NOT IS_ABSOLUTE "${common_dir}")
                        set(common_dir "${git_dir}/${common_dir}")
                    endif()
                    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${git_dir}/commondir")
                endif()
                set(ref_files "${git_dir}/HEAD" "${common_dir}/packed-refs")
                if(head_ref)
                    list(APPEND ref_files "${git_dir}/${head_ref}" "${common_dir}/${head_ref}")
                endif()
                foreach(ref_file IN LISTS ref_files)
                    if(EXISTS "${ref_file}" AND NOT IS_DIRECTORY "${ref_file}")
                        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${ref_file}")
                    endif()
                endforeach()
                file(GLOB_RECURSE tag_files LIST_DIRECTORIES false CONFIGURE_DEPENDS "${common_dir}/refs/tags/*")
                foreach(tag_file IN LISTS tag_files)
                    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${tag_file}")
                endforeach()
            endif()
            execute_process(
                COMMAND "${GIT_EXECUTABLE}" -C "${CMAKE_CURRENT_SOURCE_DIR}" log -1 --format=%H
                RESULT_VARIABLE head_result
                OUTPUT_VARIABLE head
                ERROR_VARIABLE head_error
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_STRIP_TRAILING_WHITESPACE)
            execute_process(
                COMMAND "${GIT_EXECUTABLE}" -C "${CMAKE_CURRENT_SOURCE_DIR}" describe --tags --always
                RESULT_VARIABLE describe_result
                OUTPUT_VARIABLE described
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET)
            if(describe_result EQUAL 0 AND described MATCHES "^v[0-9]+\\.[0-9]+\\.[0-9]+"
               AND described MATCHES "^[A-Za-z0-9._+-]+$")
                string(LENGTH "${described}" described_length)
                if(described_length LESS_EQUAL 32)
                    set(version "${described}")
                endif()
            endif()
            if(NOT version AND head_result EQUAL 0 AND head MATCHES "^[0-9a-fA-F][0-9a-fA-F]+$")
                string(SUBSTRING "${head}" 0 10 version)
            endif()
            if(NOT head_result EQUAL 0)
                message(WARNING "Athena build: git could not read ${CMAKE_CURRENT_SOURCE_DIR}: ${head_error}. The extension version "
                                "falls back to the package path or v0.0.1.")
            endif()
        endif()
    endif()
    if(NOT version)
        fed_metadata_version_from_path("${CMAKE_CURRENT_SOURCE_DIR}" version)
    endif()
    if(NOT version)
        set(version "v0.0.1")
        message(WARNING "Athena build: no git metadata, package-cache version or EXTENSION_VERSION, so the fallback extension "
                        "version ${version} is stamped")
    endif()
    set(${version_var} "${version}" PARENT_SCOPE)
endfunction()

function(fed_stamp_extension_metadata target summary_var)
    if(NOT FEDERATION_STAMP_METADATA)
        set(${summary_var} "OFF (FEDERATION_STAMP_METADATA)" PARENT_SCOPE)
        return()
    endif()
    set(append_script "${DUCKDB_SOURCE_DIR}/scripts/append_metadata.cmake")
    set(null_file "${DUCKDB_SOURCE_DIR}/scripts/null.txt")
    foreach(input IN ITEMS "${append_script}" "${null_file}")
        if(NOT EXISTS "${input}")
            message(FATAL_ERROR "Athena build: '${input}' was not found, and DUCKDB_SOURCE_DIR must carry DuckDB's own footer writer")
        endif()
    endforeach()
    fed_metadata_platform(platform platform_file)
    fed_metadata_duckdb_version(duckdb_version)
    fed_metadata_extension_version(extension_version)
    fed_metadata_check_field("platform" "${platform}")
    fed_metadata_check_field("DuckDB version" "${duckdb_version}")
    fed_metadata_check_field("extension version" "${extension_version}")
    add_custom_command(TARGET ${target} POST_BUILD
        COMMAND "${CMAKE_COMMAND}"
            -DABI_TYPE=CPP
            "-DEXTENSION=$<TARGET_FILE:${target}>"
            "-DPLATFORM_FILE=${platform_file}"
            "-DVERSION_FIELD=${duckdb_version}"
            "-DEXTENSION_VERSION=${extension_version}"
            "-DNULL_FILE=${null_file}"
            -P "${append_script}"
        COMMENT "Appending the DuckDB metadata footer: ${platform}, ${duckdb_version}, ${extension_version}"
        VERBATIM)
    set(${summary_var} "${platform} / ${duckdb_version} / ${extension_version}" PARENT_SCOPE)
endfunction()
