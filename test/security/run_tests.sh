#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_ROOT="$(cd "$HERE/../.." && pwd)"
CXX="${CXX:-g++}"
OUT="$(mktemp -d)/fed_security_tests"

"$CXX" -std=c++17 -Wall -Wextra -Werror -I "$SRC_ROOT/src" \
    "$HERE/security_tests.cpp" \
    "$SRC_ROOT/src/transport/arrow_ipc/schema_compare.cpp" \
    "$SRC_ROOT/src/transport/arrow_ipc/schema_cache_key.cpp" \
    "$SRC_ROOT/src/aws/endpoint_validation.cpp" \
    "$SRC_ROOT/src/aws/result_output.cpp" \
    -o "$OUT"

"$OUT"

REDACT_OUT="$(mktemp -d)/fed_log_redaction_tests"

"$CXX" -std=c++17 -Wall -Wextra -Werror -I "$SRC_ROOT/src" \
    "$HERE/logging_redaction_tests.cpp" \
    "$SRC_ROOT/src/diagnostics/log_redaction.cpp" \
    -o "$REDACT_OUT"

"$REDACT_OUT"

for pin in 'src/settings/attach_options.cpp RefuseClientOutputLocation\(options\);' \
           'src/source/athena_source.cpp FederationCheckAthenaResultHome\('; do
    grep -qE "^[[:space:]]*[^/]*${pin#* }" "$SRC_ROOT/${pin%% *}" \
        || { echo "FAIL: ${pin%% *} no longer calls ${pin#* }" >&2; exit 1; }
done

"$SRC_ROOT/test/integration/security/check_canaries.sh"
