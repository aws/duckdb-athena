// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "unit.hpp"

#include <cstdio>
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
  for (auto& test : Registry()) {
    try {
      test.body();
    } catch (std::exception& ex) {
      Check(false, std::string(test.name) + ": uncaught exception: " + ex.what());
    } catch (...) {
      Check(false, std::string(test.name) + ": uncaught non-std exception");
    }
  }
  std::printf("%s: %zu tests, %d checks, %d failures\n", suite, Registry().size(), Totals().checks.load(),
              Totals().failures.load());
  return Totals().failures == 0 ? 0 : 1;
}

}  // namespace fedtest
