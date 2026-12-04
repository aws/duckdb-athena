# Building and testing

Run these commands from the repository root.

## Requirements

- CMake 3.15 or newer and a C++17 compiler.
- GCC 12.4 or newer on Linux, Apple Clang on macOS, or MSVC on Windows.
- A DuckDB source tree matching the extension's target version.

Compiler warnings are errors by default for the extension and its tests (`-Werror` on GCC/Clang,
`/WX` on MSVC). Pass `-DTREAT_WARNINGS_AS_ERRORS=OFF` to disable this for a local build.

## Build from source

This example builds against DuckDB v2.0.1 on Linux or macOS:

```bash
git clone --branch v2.0.1 --depth 1 https://github.com/duckdb/duckdb.git
cmake -S duckdb -B duckdb/build/shared -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON \
    -DBUILD_UNITTESTS=OFF
cmake --build duckdb/build/shared --parallel
cmake --build duckdb/build/shared --target duckdb_platform

cmake -S . -B build-ext -DCMAKE_BUILD_TYPE=Release -DDUCKDB_SOURCE_DIR="$PWD/duckdb" \
    -DDUCKDB_VERSION=v2.0.1 -DBUILD_TESTING=OFF
cmake --build build-ext --parallel
```

The output is `build-ext/athena.duckdb_extension`. Local builds are unsigned; load them in a test
session started with `duckdb/build/shared/duckdb -unsigned`:

```sql
LOAD '/path/to/build-ext/athena.duckdb_extension';
```

Unsigned mode disables signature checks for every extension in that session. Use it only for local testing.

## Tests

Enable tests, rebuild, and run CTest:

```bash
cmake -S . -B build-ext -DBUILD_TESTING=ON
cmake --build build-ext --parallel
(cd build-ext && ctest --output-on-failure)
```

Unit tests use synthetic HTTP responses and need no AWS credentials or network access.
To run the standalone security tests without building DuckDB:

```bash
test/security/run_tests.sh
```

## Formatting

Use clang-format 15. Builds format source files automatically when that version is available.
Pass `-DFEDERATION_FORMAT=CHECK` to check formatting without changing files.
