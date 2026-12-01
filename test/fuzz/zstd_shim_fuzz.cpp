// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <cstring>

#include "harness.hpp"
#include "ipc_builder.hpp"
#include "zstd.h"

namespace {

constexpr size_t MAX_DECOMPRESSED_BYTES = 1 << 20;

std::string CompressedBuffer(const std::string& raw) {
  std::string frame(ZSTD_compressBound(raw.size()), '\0');
  frame.resize(ZSTD_compress(&frame[0], frame.size(), raw.data(), raw.size(), ZSTD_maxCLevel()));
  return fedtest::Bytes<int64_t>(static_cast<int64_t>(raw.size())) + frame;
}

}  // namespace

extern "C" int LLVMFuzzerInitialize(int* argc, char*** argv) {
  fedfuzz::WriteSeeds(*argc, *argv, {CompressedBuffer(std::string(4096, 'a')), CompressedBuffer("abc")});
  return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  int64_t declared = 0;
  if (size < sizeof(declared)) {
    return 0;
  }
  std::memcpy(&declared, data, sizeof(declared));
  if (declared < 0) {
    return 0;
  }
  std::string decompressed(std::min<size_t>(static_cast<size_t>(declared), MAX_DECOMPRESSED_BYTES), '\0');
  const size_t code =
      ZSTD_decompress(&decompressed[0], decompressed.size(), data + sizeof(declared), size - sizeof(declared));
  if (ZSTD_isError(code)) {
    (void)ZSTD_getErrorName(code);
  }
  return 0;
}
