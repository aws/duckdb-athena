// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <exception>
#include <string>
#include <vector>

#include "diagnostics/log.hpp"
#include "duckdb/common/exception.hpp"

namespace fedfuzz {

constexpr uint8_t MODE_TAB = 0x80;
constexpr uint8_t MODE_RPC = 0x40;
constexpr uint8_t MODE_WIDTH_MASK = 0x1f;

struct Mode {
  size_t width;
  bool tab;
  bool rpc;
};

Mode ModeOf(uint8_t byte);

char ModeByte(size_t width, bool tab, bool rpc = false);

void WriteSeeds(int argc, char** argv, const std::vector<std::string>& seeds);

template <class Body>
void ParseOrRefuse(Body body) {
  try {
    body();
  } catch (std::exception& refusal) {
    duckdb::FederationRethrowFatal(refusal);
  }
}

inline std::string Input(const uint8_t* data, size_t size) {
  return std::string(reinterpret_cast<const char*>(data), size);
}

}  // namespace fedfuzz
