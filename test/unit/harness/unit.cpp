// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "unit.hpp"

#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>

namespace fedtest {

Counters& Totals() {
  static Counters counters;
  return counters;
}

void Check(bool condition, const std::string& what) {
  Totals().checks++;
  if (!condition) {
    Totals().failures++;
    std::fprintf(stderr, "FAIL: %s\n", what.c_str());
  }
}

void CheckThrows(const std::function<void()>& body, const std::string& needle, const std::string& what) {
  try {
    body();
  } catch (std::exception& ex) {
    Check(needle.empty() || Contains(ex.what(), needle),
          what + ": threw, but message lacks [" + needle + "]: " + ex.what());
    return;
  }
  Check(false, what + ": did not throw");
}

void CheckNoThrow(const std::function<void()>& body, const std::string& what) {
  try {
    body();
    Check(true, what);
  } catch (std::exception& ex) {
    Check(false, what + ": threw " + ex.what());
  }
}

std::vector<TestCase>& Registry() {
  static std::vector<TestCase> tests;
  return tests;
}

int RunAll(const char* suite) {
  if (Registry().empty()) {
    std::fprintf(stderr, "FAIL: %s registered no tests\n", suite);
    return 1;
  }
  const bool named = std::getenv("FEDTEST_NAMES") != nullptr;
  const char* only = std::getenv("FEDTEST_FILTER");
  const char* count_option = std::getenv("FEDTEST_SHARD_COUNT");
  const char* index_option = std::getenv("FEDTEST_SHARD_INDEX");
  size_t shard_count = 1;
  size_t shard_index = 0;
  auto parse = [](const char* text, size_t& value) {
    if (!text) {
      return false;
    }
    const auto end = text + std::strlen(text);
    const auto result = std::from_chars(text, end, value);
    return result.ec == std::errc() && result.ptr == end;
  };
  if (count_option || index_option) {
    if (!parse(count_option, shard_count) || !parse(index_option, shard_index) || shard_count == 0 ||
        shard_count > Registry().size() || shard_index >= shard_count) {
      std::fprintf(stderr, "FAIL: %s has invalid FEDTEST_SHARD_COUNT/FEDTEST_SHARD_INDEX\n", suite);
      return 1;
    }
  }
  size_t matched = 0;
  size_t executed = 0;
  for (auto& test : Registry()) {
    if (only && std::string(test.name).find(only) == std::string::npos) {
      continue;
    }
    if (matched++ % shard_count != shard_index) {
      continue;
    }
    ++executed;
    if (named) {
      std::fprintf(stderr, "TEST: %s\n", test.name);
    }
    try {
      test.body();
    } catch (std::exception& ex) {
      Check(false, std::string(test.name) + ": uncaught exception: " + ex.what());
    } catch (...) {
      Check(false, std::string(test.name) + ": uncaught non-std exception");
    }
  }
  if (executed == 0) {
    std::fprintf(stderr, "FAIL: %s selected no tests\n", suite);
    return 1;
  }
  std::printf("%s: %zu tests, %d checks, %d failures\n", suite, executed, Totals().checks.load(),
              Totals().failures.load());
  return Totals().failures == 0 ? 0 : 1;
}

}  // namespace fedtest
