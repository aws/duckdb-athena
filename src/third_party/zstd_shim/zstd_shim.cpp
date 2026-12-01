// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "zstd.h"

namespace duckdb_zstd {

size_t ZSTD_decompress(void *dst, size_t dstCapacity, const void *src, size_t compressedSize);
unsigned ZSTD_isError(size_t code);
const char *ZSTD_getErrorName(size_t code);
size_t ZSTD_compress(void *dst, size_t dstCapacity, const void *src, size_t srcSize,
                     int compressionLevel);
size_t ZSTD_compressBound(size_t srcSize);
int ZSTD_maxCLevel(void);
int ZSTD_minCLevel(void);

} // namespace duckdb_zstd

extern "C" {

size_t ZSTD_decompress(void *dst, size_t dstCapacity, const void *src, size_t compressedSize) {
	return duckdb_zstd::ZSTD_decompress(dst, dstCapacity, src, compressedSize);
}

unsigned ZSTD_isError(size_t code) {
	return duckdb_zstd::ZSTD_isError(code);
}

const char *ZSTD_getErrorName(size_t code) {
	return duckdb_zstd::ZSTD_getErrorName(code);
}

size_t ZSTD_compress(void *dst, size_t dstCapacity, const void *src, size_t srcSize,
                     int compressionLevel) {
	return duckdb_zstd::ZSTD_compress(dst, dstCapacity, src, srcSize, compressionLevel);
}

size_t ZSTD_compressBound(size_t srcSize) {
	return duckdb_zstd::ZSTD_compressBound(srcSize);
}

int ZSTD_maxCLevel(void) {
	return duckdb_zstd::ZSTD_maxCLevel();
}

int ZSTD_minCLevel(void) {
	return duckdb_zstd::ZSTD_minCLevel();
}

}
