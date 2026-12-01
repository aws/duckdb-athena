// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "source/csv_parser.hpp"
#include "source/row_scan.hpp"
#include "yyjson.hpp"

namespace duckdb {

constexpr idx_t ATHENA_ROW_CELL_RETAINED_BYTES = 64 * 1024;

void AthenaRowCellsFrom(const std::vector<AthenaCsvColumn>& columns, vector<AthenaRowCell>& row,
                        const vector<bool>* wanted = nullptr);

void AthenaRowFromJsonData(duckdb_yyjson::yyjson_val* data, const char* value_key, idx_t width, const string& label,
                           idx_t row_index, vector<AthenaRowCell>& row, const vector<bool>* wanted = nullptr);

void AthenaRowFromTabDelimitedJson(duckdb_yyjson::yyjson_val* data, const char* value_key, idx_t width,
                                   const string& label, idx_t row_index, vector<AthenaRowCell>& row,
                                   const vector<bool>* wanted = nullptr);

}
