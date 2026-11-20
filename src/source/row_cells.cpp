// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/row_cells.hpp"

#include "aws/json_document.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {

string RowName(const string& label, const string* text, idx_t row_index) {
  return text ? "a row of " + label
              : StringUtil::Format("row %llu of %s", static_cast<unsigned long long>(row_index), label);
}

string RowPreview(const string* text) { return text ? ": " + AthenaTextPreview(*text) : string(); }

void ReleaseLargeCells(vector<AthenaRowCell>& row) {
  for (auto& cell : row) {
    if (cell.value.capacity() > ATHENA_ROW_CELL_RETAINED_BYTES) {
      string().swap(cell.value);
    }
  }
}

bool Unwanted(const vector<bool>* wanted, idx_t index) { return wanted && index < wanted->size() && !(*wanted)[index]; }

void TabDelimitedRow(duckdb_yyjson::yyjson_val* data, const char* value_key, idx_t width, const string& label,
                     const string* text, idx_t row_index, vector<AthenaRowCell>& row, const vector<bool>* wanted) {
  std::vector<AthenaCsvColumn> columns(width);
  if (!AthenaParseTabDelimitedLine(ReadString(duckdb_yyjson::yyjson_arr_get_first(data), value_key), columns)) {
    throw FederationError<InvalidInputException>(FederationOperation::RESULT,
                                                 "%s is not the tab-delimited text Athena writes%s",
                                                 RowName(label, text, row_index), RowPreview(text));
  }
  AthenaRowCellsFrom(columns, row, wanted);
}

}

void AthenaRowCellsFrom(const std::vector<AthenaCsvColumn>& columns, vector<AthenaRowCell>& row,
                        const vector<bool>* wanted) {
  row.resize(columns.size());
  for (idx_t i = 0; i < columns.size(); i++) {
    if (Unwanted(wanted, i)) {
      row[i].value.clear();
      row[i].is_null = true;
      continue;
    }
    row[i].value = columns[i].column;
    row[i].is_null = !columns[i].is_data_set;
  }
}

void AthenaRowFromJsonData(duckdb_yyjson::yyjson_val* data, const char* value_key, idx_t width, bool tab_delimited,
                           const string& label, const string* text, idx_t row_index, vector<AthenaRowCell>& row,
                           const vector<bool>* wanted) {
  ReleaseLargeCells(row);
  const idx_t count = duckdb_yyjson::yyjson_arr_size(data);
  if (tab_delimited && count == 1) {
    TabDelimitedRow(data, value_key, width, label, text, row_index, row, wanted);
    return;
  }
  if (count != width) {
    throw FederationError<InvalidInputException>(
        FederationOperation::RESULT, "%s carries %llu values where %llu columns were described%s",
        RowName(label, text, row_index), static_cast<unsigned long long>(count), static_cast<unsigned long long>(width),
        RowPreview(text));
  }
  row.resize(width);
  size_t index, max;
  duckdb_yyjson::yyjson_val* datum;
  yyjson_arr_foreach(data, index, max, datum) {
    if (Unwanted(wanted, index)) {
      row[index].value.clear();
      row[index].is_null = true;
      continue;
    }
    auto* cell = duckdb_yyjson::yyjson_obj_get(datum, value_key);
    row[index].is_null = !cell || !duckdb_yyjson::yyjson_is_str(cell);
    if (row[index].is_null) {
      row[index].value.clear();
    } else {
      row[index].value.assign(duckdb_yyjson::yyjson_get_str(cell), duckdb_yyjson::yyjson_get_len(cell));
    }
  }
}

}
