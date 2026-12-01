// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// The protobuf bytes of an Athena result metadata sidecar (<result>.csv.metadata), built field by field so a test
// can describe columns the way the service writes them.

#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace fedtest {

inline std::string Varint(uint64_t value) {
  std::string out;
  while (value >= 0x80) {
    out.push_back(static_cast<char>((value & 0x7f) | 0x80));
    value >>= 7;
  }
  out.push_back(static_cast<char>(value));
  return out;
}

inline std::string VarintField(char tag, uint64_t value) { return std::string(1, tag) + Varint(value); }

inline std::string BytesField(char tag, const std::string &bytes) {
  return std::string(1, tag) + Varint(bytes.size()) + bytes;
}

inline std::string SidecarColumn(const std::string &name, const std::string &athena_type, uint64_t precision,
                                 uint64_t scale) {
  return BytesField('\x22', BytesField('\x0a', "hive") + BytesField('\x22', name) + BytesField('\x2a', name) +
                                BytesField('\x32', athena_type) + VarintField('\x38', precision) +
                                VarintField('\x40', scale) + VarintField('\x48', 3) +
                                VarintField('\x50', athena_type == "varchar" ? 1 : 0));
}

inline std::string Sidecar(const std::string &execution_id, const std::string &leading_fields,
                           const std::vector<std::string> &columns) {
  std::string out = BytesField('\x0a', execution_id) + leading_fields;
  for (const auto &column : columns) {
    out += column;
  }
  return out;
}

}  // namespace fedtest
