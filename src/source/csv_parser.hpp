// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <istream>
#include <string>
#include <vector>

namespace duckdb {

struct AthenaCsvColumn {
  std::string column;
  bool is_data_set = false;
};

bool AthenaReadCsvPhysicalLine(std::istream& is, std::string& line);

bool AthenaParseCsvLine(std::istream& is, std::string& line, std::vector<AthenaCsvColumn>& columns);

bool AthenaParseTabDelimitedLine(const std::string& current_line, std::vector<AthenaCsvColumn>& columns);

}  // namespace duckdb
