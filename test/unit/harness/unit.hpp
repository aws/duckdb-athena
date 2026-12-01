// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <functional>
#include <string>
#include <vector>

namespace fedtest {

struct Counters {
  std::atomic<int> checks{0};
  std::atomic<int> failures{0};
};

Counters& Totals();

void Check(bool condition, const std::string& what);

inline void CheckEq(const std::string& got, const std::string& want, const std::string& what) {
  Check(got == want, what + "\n    got:  [" + got + "]\n    want: [" + want + "]");
}

inline bool Contains(const std::string& haystack, const std::string& needle) {
  return haystack.find(needle) != std::string::npos;
}

inline std::string Joined(const std::vector<std::string>& rows) {
  std::string out;
  for (auto& row : rows) {
    out += (out.empty() ? "" : ";") + row;
  }
  return out;
}

inline std::string CountedAnswer(size_t bytes, const std::string& kind = "answer") {
  return "a " + std::to_string(bytes) + "-byte " + kind + " that is not a service error document";
}

inline bool AnyContains(const std::vector<std::string>& haystack, const std::string& needle) {
  for (auto& entry : haystack) {
    if (Contains(entry, needle)) {
      return true;
    }
  }
  return false;
}

void CheckThrows(const std::function<void()>& body, const std::string& needle, const std::string& what);

template <class RESULT>
auto ValueAt(RESULT& result, size_t column, size_t row) -> decltype(result.Collection().GetRows().GetValue(0, 0)) {
  return result.Collection().GetRows().GetValue(column, row);
}

void CheckNoThrow(const std::function<void()>& body, const std::string& what);

struct TestCase {
  const char* name;
  void (*body)();
};

std::vector<TestCase>& Registry();

struct Registrar {
  Registrar(const char* name, void (*body)()) { Registry().push_back({name, body}); }
};

int RunAll(const char* suite);

}

#define FED_TEST_CONCAT2(a, b) a##b
#define FED_TEST_CONCAT(a, b) FED_TEST_CONCAT2(a, b)

#define FED_TEST(name)                                                                  \
  static void name();                                                                   \
  static ::fedtest::Registrar FED_TEST_CONCAT(fed_test_registrar_, name)(#name, &name); \
  static void name()

#define FED_TEST_MAIN(suite) \
  int main() { return ::fedtest::RunAll(suite); }
