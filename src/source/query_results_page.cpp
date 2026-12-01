// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/query_results_page.hpp"

#include "aws/json_document.hpp"
#include "diagnostics/failure.hpp"
#include "source/csv_parser.hpp"
#include "source/row_cells.hpp"

namespace duckdb {

namespace {

constexpr const char* VARCHAR_VALUE = "VarCharValue";

string PagesLabel(const string& query_id) { return "the GetQueryResults pages of execution " + query_id; }

}

AthenaRowPage AthenaParseQueryResultsPage(const string& body, idx_t width, bool tab_delimited, const string& query_id,
                                          idx_t first_row, const vector<bool>* wanted) {
  const auto label = PagesLabel(query_id);
  JsonDocument doc(body, label);
  auto* result_set = duckdb_yyjson::yyjson_obj_get(doc.root, "ResultSet");
  auto* rows = result_set ? duckdb_yyjson::yyjson_obj_get(result_set, "Rows") : nullptr;
  if (!rows || !duckdb_yyjson::yyjson_is_arr(rows)) {
    throw FederationError<IOException>(FederationOperation::RESULT, "a page of %s carries no ResultSet.Rows: %s", label,
                                       AthenaTextPreview(body));
  }
  AthenaRowPage page;
  size_t index, max;
  duckdb_yyjson::yyjson_val* row;
  yyjson_arr_foreach(rows, index, max, row) {
    auto* data = duckdb_yyjson::yyjson_obj_get(row, "Data");
    if (!data || !duckdb_yyjson::yyjson_is_arr(data)) {
      throw FederationError<InvalidInputException>(FederationOperation::RESULT, "row %llu of %s carries no Data",
                                                   static_cast<unsigned long long>(first_row + index), label);
    }
    page.rows.emplace_back();
    if (tab_delimited && duckdb_yyjson::yyjson_arr_size(data) == 1) {
      AthenaRowFromTabDelimitedJson(data, VARCHAR_VALUE, width, label, first_row + index, page.rows.back(), wanted);
    } else {
      AthenaRowFromJsonData(data, VARCHAR_VALUE, width, label, first_row + index, page.rows.back(), wanted);
    }
  }
  page.next_token = ReadString(doc.root, "NextToken");
  return page;
}

AthenaRowPage FederationAthenaQueryResultsPage(ClientContext& context, const FederationAthenaConfig& config,
                                               const string& query_id, idx_t width, bool tab_delimited,
                                               const string& next_token, idx_t first_row, const vector<bool>* wanted) {
  return AthenaParseQueryResultsPage(
      FederationAthenaQueryResults(context, config, query_id, ATHENA_QUERY_RESULTS_PAGE_ROWS, next_token), width,
      tab_delimited, query_id, first_row, wanted);
}

}
