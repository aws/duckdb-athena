// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

size_t ZSTD_decompress(void *dst, size_t dstCapacity, const void *src, size_t compressedSize);

unsigned ZSTD_isError(size_t code);

const char *ZSTD_getErrorName(size_t code);

size_t ZSTD_compress(void *dst, size_t dstCapacity, const void *src, size_t srcSize,
                     int compressionLevel);

size_t ZSTD_compressBound(size_t srcSize);

int ZSTD_maxCLevel(void);

int ZSTD_minCLevel(void);

#ifdef __cplusplus
}
#endif
