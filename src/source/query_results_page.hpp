// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "aws/athena_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "settings/attach_options.hpp"
#include "source/row_scan.hpp"

namespace duckdb {

constexpr idx_t ATHENA_QUERY_RESULTS_PAGE_ROWS = 1000;

constexpr idx_t ATHENA_MAX_CONSECUTIVE_EMPTY_PAGES = 1000;

struct AthenaRowPage {
  vector<vector<AthenaRowCell>> rows;
  string next_token;
};

AthenaRowPage AthenaParseQueryResultsPage(const string& body, idx_t width, bool tab_delimited, const string& query_id,
                                          idx_t first_row = 0, const vector<bool>* wanted = nullptr);

AthenaRowPage FederationAthenaQueryResultsPage(ClientContext& context, const FederationAthenaConfig& config,
                                               const string& query_id, idx_t width, bool tab_delimited,
                                               const string& next_token, idx_t first_row,
                                               const vector<bool>* wanted = nullptr);

}
