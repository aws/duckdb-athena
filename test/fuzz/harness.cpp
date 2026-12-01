// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "harness.hpp"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <system_error>

#ifndef FED_FUZZ_MEMORY_LIMIT_MB
#error FED_FUZZ_MEMORY_LIMIT_MB must be defined by test/fuzz/CMakeLists.txt
#endif

#define FEDFUZZ_STRINGIZE(x) FEDFUZZ_STRINGIZE_VALUE(x)
#define FEDFUZZ_STRINGIZE_VALUE(x) #x

extern "C" const char* __asan_default_options() {
  return "allocator_may_return_null=1:max_allocation_size_mb=" FEDFUZZ_STRINGIZE(FED_FUZZ_MEMORY_LIMIT_MB)
#ifdef FED_FUZZ_SYMBOLIZER
      ":external_symbolizer_path=" FED_FUZZ_SYMBOLIZER
#endif
      ;
}

extern "C" const char* __ubsan_default_options() { return "print_stacktrace=1"; }

namespace fedfuzz {

Mode ModeOf(uint8_t byte) {
  return Mode{static_cast<size_t>(1 + (byte & MODE_WIDTH_MASK)), (byte & MODE_TAB) != 0, (byte & MODE_RPC) != 0};
}

char ModeByte(size_t width, bool tab, bool rpc) {
  return static_cast<char>(((width - 1) & MODE_WIDTH_MASK) | (tab ? MODE_TAB : 0) | (rpc ? MODE_RPC : 0));
}

void WriteSeeds(int argc, char** argv, const std::vector<std::string>& seeds) {
  for (int i = 1; i < argc; i++) {
    const std::string arg(argv[i]);
    std::error_code error;
    if (arg.empty() || arg[0] == '-' || !std::filesystem::is_directory(arg, error)) {
      continue;
    }
    for (size_t n = 0; n < seeds.size(); n++) {
      std::ofstream seed(arg + "/seed-" + std::to_string(n), std::ios::binary);
      seed.write(seeds[n].data(), static_cast<std::streamsize>(seeds[n].size()));
      seed.close();
      if (!seed) {
        std::abort();
      }
    }
    return;
  }
}

}  // namespace fedfuzz
