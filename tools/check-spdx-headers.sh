#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

cd "${1:-$(dirname "$0")/..}"
if [ ! -f CMakeLists.txt ]; then
    echo "spdx headers: $(pwd) is not the repository root" >&2
    exit 2
fi

notice='Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.'
spdx='SPDX-License-Identifier: Apache-2.0'

tracked() {
    if [ -e .git ] && command -v git > /dev/null; then
        git -c core.quotePath=false ls-files --cached \
            | awk '/^"/ { print "spdx headers: cannot handle the quoted path " $0 > "/dev/stderr"; exit 1 } { print }'
        return
    fi
    find . \( -path ./.git -o -path './build*' -o -path ./duckdb \) -prune -o -type f -print | sed 's|^\./||' | LC_ALL=C sort
}

bad=0 total=0
list="$(tracked)"
while IFS= read -r file; do
    if [ -z "$file" ] || [ -L "$file" ]; then continue; fi
    case "$file" in
        src/third_party/zstd_shim/*) ;;
        src/third_party/*) continue ;;
    esac
    case "$file" in
        *.cpp|*.hpp|*.c|*.h) prefix='// ' ;;
        *.cmake|*.sh|CMakeLists.txt|*/CMakeLists.txt) prefix='# ' ;;
        *) continue ;;
    esac
    total=$((total + 1))
    if [ ! -f "$file" ] || [ ! -r "$file" ]; then
        echo "$file:1: missing, or not a readable regular file, in the working tree"
        bad=$((bad + 1))
        continue
    fi
    top="$(head -n 4 -- "$file")"
    if [ "$(grep -c -x -F -- "$prefix$notice" <<< "$top")" -eq 1 ] && [ "$(grep -c -x -F -- "$prefix$spdx" <<< "$top")" -eq 1 ]; then
        continue
    fi
    line=1
    case "$top" in '#!'*) line=2 ;; esac
    if [[ "$top" == $'\xEF\xBB\xBF'* || "$top" == *$'\r'* ]]; then
        echo "$file:1: has a byte order mark or CRLF line endings; make it plain LF first"
    else
        echo "$file:$line: missing header"
    fi
    bad=$((bad + 1))
done <<< "$list"

if [ "$total" -eq 0 ]; then
    echo "spdx headers: no source file found under $(pwd)" >&2
    exit 1
fi
echo "spdx headers: $((total - bad)) of $total source files carry the header"
if [ "$bad" -ne 0 ]; then
    echo "spdx headers: every tracked C, C++, CMake and shell file outside src/third_party opens with these two comment lines, after any shebang: $notice / $spdx"
    exit 1
fi
