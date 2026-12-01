# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

function(run_case label expected_status expected_names)
    execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env
            --unset=FEDTEST_FILTER --unset=FEDTEST_SHARD_COUNT --unset=FEDTEST_SHARD_INDEX
            --unset=FEDTEST_RUNNER_FAILURE "FEDTEST_NAMES=1" ${ARGN} "${RUNNER}"
        RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE errors)
    if(NOT "${status}" STREQUAL "${expected_status}")
        message(FATAL_ERROR "${label}: expected exit ${expected_status}, got ${status}\n${output}\n${errors}")
    endif()
    string(REGEX MATCHALL "TEST: [A-Za-z]+" names "${errors}")
    string(REPLACE "TEST: " "" names "${names}")
    if(NOT "${names}" STREQUAL "${expected_names}")
        message(FATAL_ERROR "${label}: expected cases '${expected_names}', got '${names}'\n${output}\n${errors}")
    endif()
    if(names)
        list(LENGTH names count)
        if(NOT output MATCHES "runner_cases: ${count} tests, ${count} checks, [01] failures")
            message(FATAL_ERROR "${label}: incorrect executed-case counts\n${output}")
        endif()
    elseif(NOT errors MATCHES "FAIL:")
        message(FATAL_ERROR "${label}: empty selection did not report a failure\n${output}\n${errors}")
    endif()
endfunction()

run_case(default 0 "RunnerAlpha;RunnerBeta;RunnerGamma;RunnerDelta;RunnerEpsilon")
run_case(single 0 "RunnerAlpha;RunnerBeta;RunnerGamma;RunnerDelta;RunnerEpsilon"
    FEDTEST_SHARD_COUNT=1 FEDTEST_SHARD_INDEX=0)
run_case(two_first 0 "RunnerAlpha;RunnerGamma;RunnerEpsilon" FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=0)
run_case(two_second 0 "RunnerBeta;RunnerDelta" FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=1)
run_case(four_first 0 "RunnerAlpha;RunnerEpsilon" FEDTEST_SHARD_COUNT=4 FEDTEST_SHARD_INDEX=0)
run_case(four_second 0 "RunnerBeta" FEDTEST_SHARD_COUNT=4 FEDTEST_SHARD_INDEX=1)
run_case(four_third 0 "RunnerGamma" FEDTEST_SHARD_COUNT=4 FEDTEST_SHARD_INDEX=2)
run_case(four_fourth 0 "RunnerDelta" FEDTEST_SHARD_COUNT=4 FEDTEST_SHARD_INDEX=3)
run_case(filtered 0 "RunnerGamma" FEDTEST_FILTER=Gamma)
run_case(filtered_shard 0 "RunnerGamma" FEDTEST_FILTER=Gamma FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=0)
run_case(empty_filter 1 "" FEDTEST_FILTER=Missing)
run_case(empty_shard 1 "" FEDTEST_FILTER=Gamma FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=1)
run_case(failure 1 "RunnerAlpha;RunnerGamma;RunnerEpsilon"
    FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=0 FEDTEST_RUNNER_FAILURE=1)
run_case(missing_index 1 "" FEDTEST_SHARD_COUNT=2)
run_case(missing_count 1 "" FEDTEST_SHARD_INDEX=0)
run_case(zero_count 1 "" FEDTEST_SHARD_COUNT=0 FEDTEST_SHARD_INDEX=0)
run_case(too_many_shards 1 "" FEDTEST_SHARD_COUNT=6 FEDTEST_SHARD_INDEX=0)
run_case(outside_index 1 "" FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=2)
run_case(negative_index 1 "" FEDTEST_SHARD_COUNT=2 FEDTEST_SHARD_INDEX=-1)
run_case(empty_count 1 "" FEDTEST_SHARD_COUNT= FEDTEST_SHARD_INDEX=0)
run_case(malformed_count 1 "" FEDTEST_SHARD_COUNT=2x FEDTEST_SHARD_INDEX=0)
run_case(overflow_count 1 "" FEDTEST_SHARD_COUNT=999999999999999999999999999999 FEDTEST_SHARD_INDEX=0)
