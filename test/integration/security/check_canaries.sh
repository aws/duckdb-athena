#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
status=0

shopt -s nullglob
tests=("$HERE"/*.test)
if [ ${#tests[@]} -eq 0 ]; then
  echo "FAIL: no .test canaries found in $HERE" >&2
  exit 1
fi

for test_file in "${tests[@]}"; do
  name="$(basename "$test_file")"
  file_ok=1

  for directive in 'require httpfs' 'require aws' 'require athena' 'require-env ATHENA_IT' \
      'require-env ATHENA_TEST_REGION' 'require-env ATHENA_TEST_WORKGROUP'; do
    if ! grep -Eq "^$directive\$" "$test_file"; then
      echo "FAIL: $name is missing '$directive'" >&2
      file_ok=0
    fi
  done

  if ! awk '
    function unclosed() { printf("FAIL: %s: %s at line %d has no ---- separator\n", FILENAME, kind, line) > "/dev/stderr"; rc = 1 }
    function empty() { printf("FAIL: %s: %s at line %d has no expected text after ----\n", FILENAME, kind, line) > "/dev/stderr"; rc = 1 }
    function glued() { printf("FAIL: %s: %s at line %d runs into the next directive without a blank line\n", FILENAME, kind, line) > "/dev/stderr"; rc = 1 }
    /^(statement|query|require|require-env|loop|endloop|foreach|mode|load|restart|halt)([ \t]|$)/ {
      if (reading) glued(); reading = 0
      if (expecting && kind == "statement error") empty(); expecting = 0
    }
    expecting { expecting = 0; if ($0 == "") { if (kind == "statement error") empty() } else reading = 1; next }
    reading { if ($0 == "") reading = 0; next }
    /^statement[ \t]+error([ \t]|$)/ { if (pending) unclosed(); pending = 1; kind = "statement error"; line = NR; next }
    /^query([ \t]|$)/ { if (pending) unclosed(); pending = 1; kind = "query"; line = NR; next }
    /^----$/ { pending = 0; expecting = 1; next }
    /^(statement|query|require|require-env|loop|endloop|foreach|mode|load|restart|halt)/ { if (pending) { unclosed(); pending = 0 } }
    END { if (pending) unclosed(); if (expecting && kind == "statement error") empty(); exit rc }
  ' "$test_file"; then
    file_ok=0
  fi

  if [ "$file_ok" -eq 1 ]; then
    echo "ok: $name"
  else
    status=1
  fi
done

if [ "$status" -eq 0 ]; then
  echo "canary parse-check: all files well-formed"
fi
exit "$status"
