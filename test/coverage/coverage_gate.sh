#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Line-coverage gate for athena.duckdb_extension.
#
# Runs gcov over every .gcno under the build directory, merges per-line hit counts across translation
# units (an inline function in a header counts once, covered if any TU ran it), and fails if the total
# over the production sources falls below the threshold. Working from the .gcno files (one per compiled
# TU) rather than the .gcda files (one per TU that ran) means a source no test executes counts as 0%
# covered instead of dropping out of the total.
#
# Production sources = every file compiled into the extension: src. Excluded: src/engine/module_entry.cpp
# (the two-line DUCKDB_CPP_EXTENSION_ENTRY, which a test binary cannot call without loading the artifact)
# and src/third_party (the zstd forwarders).
# That 0%-if-unexecuted guarantee only holds for sources the build compiled, so an unfiltered run also
# fails if any production .cpp under src has no gcov data at all (e.g. a new object
# library the test build does not compile).
#
#   coverage_gate.sh --build-dir DIR --source-dir DIR [--gcov PATH] [--threshold PCT]
#                    [--filter REGEX] [--uncovered]
#
#   --filter REGEX  only report and gate files whose source-relative path matches REGEX
#   --uncovered     also print the uncovered line numbers of each reported file
#
# Needs only bash, find, awk and the gcov matching the compiler (GCC). Exits 0 on pass, 1 below the
# threshold, 2 on a usage or setup error, including gcov failing on any translation unit.
set -euo pipefail

BUILD_DIR=""
SOURCE_DIR=""
GCOV="${GCOV:-gcov}"
THRESHOLD=90
FILTER=""
UNCOVERED=0

while [ $# -gt 0 ]; do
    case "$1" in
        --build-dir|--source-dir|--gcov|--threshold|--filter)
            if [ $# -lt 2 ]; then echo "coverage_gate: $1 needs a value" >&2; exit 2; fi ;;
    esac
    case "$1" in
        --build-dir) BUILD_DIR="$2"; shift 2 ;;
        --source-dir) SOURCE_DIR="$2"; shift 2 ;;
        --gcov) GCOV="$2"; shift 2 ;;
        --threshold) THRESHOLD="$2"; shift 2 ;;
        --filter) FILTER="$2"; shift 2 ;;
        --uncovered) UNCOVERED=1; shift ;;
        *) echo "coverage_gate: unknown argument '$1'" >&2; exit 2 ;;
    esac
done
if [ -z "$BUILD_DIR" ] || [ -z "$SOURCE_DIR" ]; then
    echo "coverage_gate: --build-dir and --source-dir are required" >&2
    exit 2
fi
# awk would read junk as 0 and pass everything, and "0.9" would quietly be a 0.9% gate.
if ! [[ "$THRESHOLD" =~ ^[0-9]+(\.[0-9]+)?$ ]] || ! awk -v t="$THRESHOLD" 'BEGIN { exit !(t >= 1 && t <= 100) }'; then
    echo "coverage_gate: --threshold must be a percentage from 1 to 100, got '$THRESHOLD'" >&2
    exit 2
fi
[ -d "$BUILD_DIR" ] || { echo "coverage_gate: --build-dir $BUILD_DIR is not a directory" >&2; exit 2; }
BUILD_DIR="$(cd "$BUILD_DIR" && pwd)"
# gcov runs from a per-TU directory below, so a relative path to it must be made absolute first.
case "$GCOV" in
    */*) [ -x "$GCOV" ] || { echo "coverage_gate: --gcov $GCOV is not an executable" >&2; exit 2; }
         GCOV="$(cd "$(dirname "$GCOV")" && pwd)/$(basename "$GCOV")" ;;
    *)   command -v "$GCOV" > /dev/null || { echo "coverage_gate: --gcov '$GCOV' is not on PATH" >&2; exit 2; } ;;
esac
# Logical pwd, not pwd -P: gcov -s matches the source path as the compiler recorded it, which keeps any
# symlink in it (a source tree is often reached through one). Resolving it would drop every production file.
[ -d "$SOURCE_DIR" ] || { echo "coverage_gate: --source-dir $SOURCE_DIR is not a directory" >&2; exit 2; }
SOURCE_DIR="$(cd "$SOURCE_DIR" && pwd)"
if [ ! -d "$SOURCE_DIR/src" ]; then
    echo "coverage_gate: --source-dir $SOURCE_DIR is not the extension source tree (no src)" >&2
    exit 2
fi

# Every production .cpp the gate expects to see (headers have no TU of their own).
EXPECTED="$(cd "$SOURCE_DIR" && find src -name '*.cpp' -not -path 'src/engine/module_entry.cpp' \
    -not -path 'src/third_party/*' | sort | tr '\n' ' ')"

WORK="$BUILD_DIR/coverage-gcov"
rm -rf "$WORK"
mkdir -p "$WORK"

mapfile -t GCNO < <(find "$BUILD_DIR" -name '*.gcno' -not -path "$WORK/*" | sort)
if [ "${#GCNO[@]}" -eq 0 ]; then
    echo "coverage_gate: no .gcno files under $BUILD_DIR - configure with -DFEDERATION_COVERAGE=ON and build first" >&2
    exit 2
fi
# The sources the build compiled, from the notes files: CMake writes <dir>/CMakeFiles/<target>.dir/<path>.gcno
# for <dir>/<path>. Taken from here rather than from gcov output, because gcov writes no .gcov for a .cpp
# with no executable lines of its own (only includes or explicit instantiations), though it was compiled.
COMPILED="$(for gcno in "${GCNO[@]}"; do echo "${gcno#"$BUILD_DIR"/}"; done \
    | sed -E 's#(^|/)CMakeFiles/[^/]+\.dir/#\1#; s#\.gcno$##' | tr '\n' ' ')"
COMPILED="$(printf '%s' "$COMPILED" | sed -E -e ':a' -e 's#[^/ ]+/__/##' -e 'ta')"
if [ -z "$(find "$BUILD_DIR" -name '*.gcda' -not -path "$WORK/*" -print -quit)" ]; then
    echo "coverage_gate: no .gcda files under $BUILD_DIR - run the tests first" >&2
    exit 2
fi

# One directory per translation unit, so two TUs reporting the same source cannot overwrite each other.
# -s/-r keep only sources under the source tree (not DuckDB's headers), -p names them by relative path.
# A TU with no .gcda never ran: gcov warns "cannot open data file, assuming not executed" and reports
# every line as unexecuted, which is what the gate wants. Any other gcov failure or diagnostic (corrupt
# or version-mismatched notes/data) would silently shrink the denominator, so it fails the gate instead.
n=0
failed=0
for gcno in "${GCNO[@]}"; do
    n=$((n + 1))
    dir="$WORK/$n"
    mkdir -p "$dir"
    rc=0
    # LC_ALL=C: the expected warning below is matched by its English text.
    (cd "$dir" && LC_ALL=C "$GCOV" -p -r -s "$SOURCE_DIR" -o "$(dirname "$gcno")" "$gcno" > /dev/null 2> gcov.err) || rc=$?
    unexpected="$(grep -v 'cannot open data file, assuming not executed' "$dir/gcov.err" || true)"
    if [ "$rc" -ne 0 ] || [ -n "$unexpected" ]; then
        echo "coverage_gate: gcov exited $rc with diagnostics on $gcno (a stale or mismatched build?):" >&2
        sed 's/^/    /' "$dir/gcov.err" >&2
        failed=$((failed + 1))
    fi
done
if [ "$failed" -gt 0 ]; then
    echo "coverage_gate: gcov reported problems on $failed of $n translation units - refusing to gate on incomplete data" >&2
    exit 2
fi

# One awk over the concatenation: every .gcov file opens with its "-:0:Source:" line, which is what
# switches the current file, so the merge sees every TU in a single pass. Strings go in through the
# environment, not -v, which would read backslashes in a --filter regex or a path as escapes.
find "$WORK" -name '*.gcov' -exec cat {} + | GATE_FILTER="$FILTER" GATE_SRC_ROOT="$SOURCE_DIR/" \
    GATE_EXPECTED="$EXPECTED" GATE_COMPILED="$COMPILED" awk -v threshold="$THRESHOLD" -v uncovered="$UNCOVERED" '
BEGIN {
    filter = ENVIRON["GATE_FILTER"]; src_root = ENVIRON["GATE_SRC_ROOT"]; expected = ENVIRON["GATE_EXPECTED"]
    n = split(ENVIRON["GATE_COMPILED"], c, " ")
    for (i = 1; i <= n; i++) compiled[c[i]] = 1
}
# The table goes to stdout and verdicts to stderr; flush first so a combined log keeps them in order.
function complain(msg) { fflush(); printf "%s\n", msg > "/dev/stderr" }
function production(path) {
    if (path ~ /^src\/engine\/module_entry\.cpp$/) return 0
    if (path ~ /^src\/third_party\//) return 0
    return path ~ /^src\//
}
{
    # gcov text: "<count>:<line>:<text>", count is "-" (no code), "#####"/"=====" (never run), or a number
    # optionally suffixed with "*" (some blocks of the line not run).
    split($0, parts, ":")
    count = parts[1]; gsub(/ /, "", count)
    line = parts[2] + 0
    if (line == 0) {
        if (parts[3] == "Source") {
            source = substr($0, index($0, "Source:") + 7)
            if (index(source, src_root) == 1) source = substr(source, length(src_root) + 1)
            keep = production(source) && (filter == "" || source ~ filter)
        }
        next
    }
    if (!keep || count == "-") next
    # Totals accumulate here rather than in END: a scan of every line per file there is quadratic in
    # the coverage data. A line counts once however many TUs report it, covered if any of them ran it.
    key = source SUBSEP line
    if (!(key in seen)) { seen[key] = 1; files[source] = 1; fileLines[source]++; if (line > maxLine[source]) maxLine[source] = line }
    sub(/\*$/, "", count)
    if (count != "#####" && count != "=====" && count + 0 > 0 && !(key in hit)) { hit[key] = 1; fileCovered[source]++ }
}
END {
    nfiles = 0
    for (f in files) names[++nfiles] = f
    # insertion sort: portable across awk implementations
    for (i = 2; i <= nfiles; i++) {
        v = names[i]; j = i - 1
        while (j > 0 && names[j] > v) { names[j + 1] = names[j]; j-- }
        names[j + 1] = v
    }
    total = 0; covered = 0
    printf "%-60s %8s %8s %7s\n", "file", "lines", "covered", "pct"
    for (i = 1; i <= nfiles; i++) {
        f = names[i]; lines = fileLines[f] + 0; ok = fileCovered[f] + 0
        total += lines; covered += ok
        # Truncated, like the total below, so a file with uncovered lines never shows 100.0%.
        printf "%-60s %8d %8d %6.1f%%\n", f, lines, ok, lines ? int(ok * 1000 / lines) / 10 : 100
        if (uncovered && ok < lines) {
            # Walking the line numbers in order lists them sorted, with no sort step.
            printf "    uncovered:"
            for (l = 1; l <= maxLine[f]; l++) if ((f SUBSEP l) in seen && !((f SUBSEP l) in hit)) printf " %d", l
            printf "\n"
        }
    }
    pct = total ? 100.0 * covered / total : 0
    # Shown to two places and truncated, not rounded, so 89.996% cannot print as a 90.00% that failed
    # a 90% gate. Computed from the counts, not from pct, so an exact 76.96% does not show as 76.95%.
    shown = total ? int(covered * 10000 / total) / 100 : 0
    printf "%-60s %8d %8d %6.2f%%\n", "TOTAL", total, covered, shown
    if (total == 0) { complain("coverage_gate: no production lines found"); exit 2 }
    if (filter == "") {
        nmissing = 0
        nexp = split(expected, want, " ")
        for (i = 1; i <= nexp; i++) {
            if (!(want[i] in compiled)) {
                complain("coverage_gate: " want[i] " has no coverage data - it is not compiled into the test build")
                nmissing++
            }
        }
        if (nmissing > 0) { complain("coverage_gate: " nmissing " production source(s) missing from the measurement"); exit 2 }
    }
    if (pct + 0.0 < threshold + 0.0) {
        complain(sprintf("coverage_gate: FAILED - line coverage %.2f%% is below the %s%% gate", shown, threshold))
        exit 1
    }
    printf "coverage_gate: PASSED - line coverage %.2f%% meets the %s%% gate\n", shown, threshold
}'
