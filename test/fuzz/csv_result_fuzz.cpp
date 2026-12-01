// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <sstream>

#include "harness.hpp"
#include "source/csv_parser.hpp"
#include "source/row_cells.hpp"
#include "source/row_scan.hpp"

namespace {

using Rows = std::vector<std::vector<std::string>>;

std::string Quoted(const std::string& field) {
  std::string out = "\"";
  for (char c : field) {
    out += c == '"' ? "\"\"" : std::string(1, c);
  }
  return out + "\"";
}

std::string Joined(const Rows& rows, bool tab) {
  std::string out;
  for (auto& row : rows) {
    for (size_t i = 0; i < row.size(); i++) {
      out += (i ? std::string(1, tab ? '\t' : ',') : std::string()) + (tab ? row[i] : Quoted(row[i]));
    }
    out += "\n";
  }
  return out;
}

std::string Seed(const Rows& rows, bool tab) {
  return std::string(1, fedfuzz::ModeByte(rows[0].size(), tab)) + Joined(rows, tab);
}

}  // namespace

extern "C" int LLVMFuzzerInitialize(int* argc, char*** argv) {
  const Rows rows{{"id", "name", "note"}, {"row-a", "alpha", "line one\nline two"}, {"row-b", "be\"ta", ""}};
  fedfuzz::WriteSeeds(*argc, *argv, {Seed(rows, false), Seed({{"id", "name"}, {"1", "x"}}, true)});
  return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  if (size == 0) {
    return 0;
  }
  const auto mode = fedfuzz::ModeOf(data[0]);
  std::vector<duckdb::AthenaCsvColumn> columns(mode.width);
  duckdb::vector<duckdb::AthenaRowCell> row;
  std::istringstream input(fedfuzz::Input(data + 1, size - 1));
  std::string line;
  fedfuzz::ParseOrRefuse([&] {
    while (duckdb::AthenaReadCsvPhysicalLine(input, line)) {
      if (mode.tab ? duckdb::AthenaParseTabDelimitedLine(line, columns)
                   : duckdb::AthenaParseCsvLine(input, line, columns)) {
        duckdb::AthenaRowCellsFrom(columns, row);
      } else {
        duckdb::AthenaTextPreview(line);
      }
    }
  });
  return 0;
}
